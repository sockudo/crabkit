//! Service layer: HTTP routing, signaling sessions, Twirp, shard wiring.

#[allow(deprecated)] // agent Job.namespace
mod agents;
mod auth;
mod cluster;
mod ctx;
pub mod keyspace;
mod limits;
mod links;
mod metrics;
mod moves;
mod net;
mod nodes;
mod psrpc;
mod relay;
mod rtc;
mod sip;
mod turn;
mod twirp;
mod twirp_io;
mod whip;

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crabkit_auth::VerificationKey;
use crabkit_config::Config;
use crabkit_rt::{RtConfig, Runtime, ShardCtx};
use crabkit_rtc::pc::RtcSettings;
use crabkit_rtc::{EngineConfig, Shard};

pub use ctx::{ServiceConfig, ShardMsg, ShardState};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

// fastrand's default seed combines time and a process-local thread ID.
// Two nodes starting on the same clock tick can otherwise register the
// same node ID and generate matching participant or RPC identifiers.
fn seed_identifiers() -> io::Result<()> {
    let mut bytes = [0; 8];
    aws_lc_rs::rand::fill(&mut bytes).map_err(|_| io::Error::other("cannot seed server identifiers"))?;
    fastrand::seed(u64::from_ne_bytes(bytes));
    Ok(())
}

/// A running server.
pub struct Server {
    runtime: Runtime<ShardMsg>,
    _control: tokio::runtime::Runtime,
    svc: Arc<ServiceConfig>,
}

impl Server {
    /// Validate config, spawn one shard per core, and start serving.
    pub fn start(mut config: Config) -> io::Result<Self> {
        config.validate().map_err(|e| io::Error::other(e.to_string()))?;
        let keys: HashMap<String, VerificationKey> =
            config.keys.iter().map(|(k, s)| (k.clone(), VerificationKey::secret(s))).collect();
        let secrets: HashMap<String, String> = config.keys.clone().into_iter().collect();
        let webhook_cfg = if config.webhook.urls.is_empty() {
            None
        } else {
            let key = config.webhook.api_key.clone();
            let secret = secrets
                .get(&key)
                .cloned()
                .ok_or_else(|| io::Error::other("webhook.api_key is not one of the configured keys"))?;
            Some(crabkit_webhook::WebhookConfig { urls: config.webhook.urls.clone(), api_key: key, api_secret: secret })
        };
        let rt_cfg = RtConfig {
            threads: config.crabkit.threads,
            pin: config.crabkit.pin_threads.unwrap_or(true),
            ..Default::default()
        };
        let shards = rt_cfg.resolved_threads();
        let nofile = limits::raise_nofile();
        let conn_limit = limits::per_shard_limit(config.crabkit.max_connections_per_shard, nofile, shards);
        if nofile < 65_536 {
            tracing::warn!(
                nofile,
                "file descriptor limit is low for a media server; raise it (ulimit -n / LimitNOFILE)"
            );
        }
        let media = net::media_plan(&config, shards)?;
        tracing::info!(
            shards,
            nofile,
            conn_limit,
            port = config.port,
            media = ?media.iter().map(|m| m.iter().map(|(_, a)| *a).collect::<Vec<_>>()).collect::<Vec<_>>(),
            "starting crabkit {VERSION}"
        );
        let turn = turn::plan(&config, &media, &secrets)?;
        if let Some(t) = &turn {
            for a in &t.udp_binds {
                net::ensure_free(*a, true)?;
            }
            for a in &t.tls_binds {
                net::ensure_free(*a, false)?;
            }
        }
        seed_identifiers()?;
        let svc = Arc::new(ServiceConfig {
            keys,
            secrets,
            node_id: crabkit_rtc::ids::new_id(crabkit_rtc::ids::NODE_PREFIX),
            version: VERSION.to_owned(),
            draining: Default::default(),
            agent_workers: Default::default(),
            stopping: Default::default(),
            conn_limit,
            last_heartbeat: Default::default(),
            load_tracks: Default::default(),
            load_bytes_per_sec: Default::default(),
            keyspace: keyspace::Keyspace::new(config.crabkit.cluster_keyspace),
            ice_base: net::ice_servers(&config, turn.as_ref().is_some_and(|t| !t.udp_urls.is_empty())),
            turn: turn.map(Arc::new),
            config,
        });
        cluster::init_forward_token(&svc.secrets);
        let svc_handle = svc.clone();
        let mut listeners = net::bind_listeners(&svc.config, shards)?;
        // prometheus: one extra listener, served by shard 0 like any HTTP port
        if svc.config.prometheus_port != 0 {
            let mut cfg = svc.config.clone();
            cfg.port = svc.config.prometheus_port;
            let mut prom = net::bind_listeners(&cfg, 1)?;
            listeners[0].append(&mut prom[0]);
        }
        let (notifier, queue) = crabkit_webhook::channel();
        let load: Arc<[std::sync::atomic::AtomicUsize]> =
            (0..shards).map(|_| std::sync::atomic::AtomicUsize::new(0)).collect();
        let queue = Arc::new(Mutex::new(Some(queue)));
        let per_shard = Arc::new(Mutex::new(listeners.into_iter().zip(media).map(Some).collect::<Vec<_>>()));
        let control = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(shards.clamp(2, 4))
            .thread_name("crabkit-control")
            .enable_all()
            .build()?;
        let handle = control.handle().clone();
        let runtime = Runtime::start(&rt_cfg, move |ctx: ShardCtx<ShardMsg>| {
            let control = handle.clone();
            let svc = svc.clone();
            let notifier = notifier.clone();
            let load = load.clone();
            let (listeners, media) = per_shard.lock().unwrap()[ctx.id.index()].take().expect("shard resources");
            let webhook =
                if ctx.id.index() == 0 { queue.lock().unwrap().take().map(|q| (q, webhook_cfg.clone())) } else { None };
            async move {
                if let Err(e) = shard_main(ctx, control, load, svc, notifier, listeners, media, webhook).await {
                    // a node with a dead shard silently loses every room
                    // hashed to it: exit so the supervisor restarts us
                    tracing::error!("shard failed, exiting: {e}");
                    std::process::exit(1);
                }
            }
        })?;
        Ok(Self { runtime, _control: control, svc: svc_handle })
    }

    pub fn join(self) {
        self.runtime.join();
    }

    /// Run `f` on every shard and wait (bounded) for the results.
    fn on_shards<R, F>(&self, f: F) -> Vec<R>
    where
        R: Send + 'static,
        F: Fn(&Rc<ShardState>) -> R + Send + Clone + 'static,
    {
        let rxs: Vec<_> = self
            .runtime
            .mesh
            .shards()
            .filter_map(|shard| {
                let (tx, rx) = crossfire::oneshot::oneshot();
                let f = f.clone();
                let msg = ShardMsg::Exec(Box::new(move |st: &Rc<ShardState>| tx.send(f(st))));
                self.runtime.mesh.send(shard, msg).ok().map(|_| rx)
            })
            .collect();
        rxs.into_iter().filter_map(|rx| rx.recv_timeout(Duration::from_secs(5)).ok()).collect()
    }

    /// Participants connected to this node.
    pub fn participants(&self) -> usize {
        self.on_shards(|st| st.shard.engine.borrow().stats().participants).into_iter().sum()
    }

    /// `crabkit.max_drain_time` (zero: wait for every participant).
    pub fn max_drain_time(&self) -> Duration {
        self.svc.config.crabkit.max_drain_time
    }

    /// Stop attracting new rooms (cluster state `SHUTTING_DOWN`); existing
    /// rooms keep running until their participants leave.
    pub fn drain(&self) {
        self.svc.draining.store(true, Ordering::Release);
    }

    /// Close every room (participants get `SERVER_SHUTDOWN`), deregister
    /// from the cluster and give leave messages and webhooks a moment to go out.
    pub fn shutdown(&self) {
        self.svc.draining.store(true, Ordering::Release);
        self.svc.stopping.store(true, Ordering::Release);
        let (done_tx, done_rx) = crossfire::oneshot::oneshot::<()>();
        let done_tx = Arc::new(Mutex::new(Some(done_tx)));
        let closed: usize = self
            .on_shards(move |st| {
                let n = st
                    .shard
                    .engine
                    .borrow_mut()
                    .close_all(crabkit_proto::DisconnectReason::ServerShutdown, Instant::now());
                st.pump_events();
                if st.id.index() == 0
                    && let Some(tx) = done_tx.lock().ok().and_then(|mut t| t.take())
                {
                    let st = st.clone();
                    tokio::task::spawn_local(async move {
                        cluster::unregister(&st).await;
                        tx.send(());
                    });
                }
                n
            })
            .into_iter()
            .sum();
        // leave the registry before exiting, so no node routes to us meanwhile
        let _ = done_rx.recv_timeout(Duration::from_secs(3));
        // room_finished webhooks need a moment longer than leave messages
        let grace = match (closed, self.svc.config.webhook.urls.is_empty()) {
            (0, _) => 100,
            (_, true) => 300,
            (_, false) => 1500,
        };
        std::thread::sleep(Duration::from_millis(grace));
    }
}

#[allow(clippy::too_many_arguments)]
async fn shard_main(
    ctx: ShardCtx<ShardMsg>,
    control: tokio::runtime::Handle,
    load: Arc<[std::sync::atomic::AtomicUsize]>,
    svc: Arc<ServiceConfig>,
    notifier: crabkit_webhook::Notifier,
    listeners: Vec<std::net::TcpListener>,
    media: Vec<(SocketAddr, SocketAddr)>,
    webhook: Option<(crabkit_webhook::Queue, Option<crabkit_webhook::WebhookConfig>)>,
) -> io::Result<()> {
    seed_identifiers()?;
    let cfg = &svc.config;
    let limiter = limits::ConnLimiter::new(svc.conn_limit, cfg.crabkit.max_connections_per_ip);
    if let Some(turn) = svc.turn.clone() {
        turn::TurnShard::start(turn, ctx.id.index(), ctx.mesh.len(), limiter.clone())?;
    }
    // ICE-TCP listeners first: only advertise TCP candidates we can serve
    let mut ice_tcp = Vec::new();
    let mut ice_tcp_listeners = Vec::new();
    for (bind, adv) in net::ice_tcp_plan(cfg, &media, ctx.id.index()) {
        match net::ice_tcp_listener(bind) {
            Ok(l) => {
                ice_tcp.push((bind, adv));
                ice_tcp_listeners.push((l, adv));
            }
            Err(e) => tracing::warn!(%bind, "ICE-TCP disabled for this address: {e}"),
        }
    }
    let provider = str0m::crypto::from_feature_flags();
    let cert = provider
        .dtls_provider
        .generate_certificate()
        .ok_or_else(|| io::Error::other("DTLS certificate generation failed"))?;
    let engine_cfg = EngineConfig {
        node_id: svc.node_id.clone(),
        region: cfg.region.clone(),
        server_version: svc.version.clone(),
        room: cfg.room.clone(),
        limit: cfg.limit.clone(),
        audio: crabkit_sfu_audio(cfg),
        rtc: RtcSettings {
            cert,
            candidates: if cfg.rtc.force_tcp && !ice_tcp.is_empty() {
                Vec::new()
            } else {
                media.iter().map(|(_, adv)| *adv).collect()
            },
            tcp_candidates: ice_tcp.iter().map(|(_, adv)| *adv).collect(),
            enabled_codecs: cfg.room.enabled_codecs.iter().map(|c| c.mime.to_ascii_lowercase()).collect(),
            ice_lite: cfg.rtc.use_ice_lite,
        },
        ice_servers: net::ice_servers(cfg, false),
        enable_data_tracks: cfg.enable_data_tracks,
        enable_participant_data_blob: cfg.enable_participant_data_blob,
        dynacast_pause_delay: cfg.video.dynacast_pause_delay,
        allow_pause: cfg.rtc.congestion_control.enabled && cfg.rtc.congestion_control.allow_pause,
        fanout_threshold: cfg.crabkit.fanout_threshold,
        participant_store: cfg.redis.is_configured(),
    };
    let (shard, recv) = Shard::new(Rc::new(engine_cfg), &media)?;
    {
        let mesh = ctx.mesh.clone();
        let tx: crabkit_rtc::RelaySender = Box::new(move |to, msgs, lane| {
            let (to, msg) = (crabkit_rt::ShardId(to), ShardMsg::Relay(msgs));
            match lane {
                crabkit_rtc::Lane::Control => mesh.send(to, msg).is_ok(),
                crabkit_rtc::Lane::Media => mesh.try_send_media(to, msg).is_ok(),
            }
        });
        shard.engine.borrow_mut().set_mesh(ctx.id.0, load, tx);
    }
    shard.spawn(recv)?;
    let redis = if cfg.redis.is_configured() {
        match control.spawn(crabkit_redis::Client::connect(cfg.redis.clone())).await.map_err(io::Error::other)? {
            Ok(c) => Some(c),
            // running as a lone node next to a cluster splits rooms between
            // the two: refuse to start instead
            Err(e) => return Err(io::Error::other(format!("redis unavailable: {e}"))),
        }
    } else {
        None
    };
    let io = redis.as_ref().map(|r| {
        let wk = &cfg.webhook.api_key;
        Rc::new(crabkit_io::Io {
            redis: r.clone(),
            webhooks: notifier.clone(),
            secrets: svc.secrets.clone(),
            webhook_key: svc.secrets.get(wk).map(|s| (wk.clone(), s.clone())),
        })
    });
    let st = Rc::new(ShardState {
        id: ctx.id,
        mesh: ctx.mesh,
        svc: svc.clone(),
        shard,
        webhooks: notifier,
        redis,
        io,
        bus: Default::default(),
        agents: Default::default(),
        nodes: Default::default(),
        links: Default::default(),
        limiter,
    });
    {
        let reg = st.links.clone();
        st.shard.engine.borrow_mut().set_link_sender(Box::new(move |link, frame| reg.send(link, frame)));
    }
    if ctx.id.index() == 0 {
        tokio::task::spawn_local(limits::sample_load(st.clone()));
    }
    if ctx.id.index() == 0 && st.redis.is_some() {
        // reachable intra-cluster address: a specific bind address if the
        // HTTP listener is restricted to one, else the node IP
        let bound: Option<IpAddr> = cfg
            .bind_addresses
            .iter()
            .filter_map(|a| a.parse::<IpAddr>().ok())
            .find(|ip| !ip.is_unspecified() && ip.is_ipv4());
        let ip = bound
            .or(cfg.rtc.node_ip.v4)
            .or(cfg.rtc.node_ip.v6)
            .or_else(detect_ipv4)
            .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
        let advertise = if cfg.crabkit.advertise_address.is_empty() {
            std::net::SocketAddr::new(ip, cfg.port).to_string()
        } else {
            cfg.crabkit.advertise_address.clone()
        };
        tracing::info!(node = %svc.node_id, %advertise, "joined cluster");
        tokio::task::spawn_local(cluster::heartbeat(st.clone(), advertise));
        let st = st.clone();
        tokio::task::spawn_local(async move { psrpc::start(&st).await });
    }

    if let Some((queue, Some(wcfg))) = webhook {
        control.spawn(crabkit_webhook::run_worker(wcfg, queue));
    } else if let Some((queue, None)) = webhook {
        // nobody listens: drain so senders never accumulate
        control.spawn(crabkit_webhook::run_worker(
            crabkit_webhook::WebhookConfig { urls: vec![], api_key: String::new(), api_secret: String::new() },
            queue,
        ));
    }

    // periodic event pump (room closes from housekeeping produce webhooks)
    {
        let st = st.clone();
        tokio::task::spawn_local(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                st.pump_events();
            }
        });
    }

    // cross-shard inbox
    {
        let st = st.clone();
        let inbox = ctx.inbox;
        tokio::task::spawn_local(async move {
            while let Ok(msg) = inbox.recv().await {
                match msg {
                    ShardMsg::Signal(h) => {
                        tokio::task::spawn_local(rtc::serve_handoff(st.clone(), *h));
                    }
                    ShardMsg::SignalRelay(h, node) => {
                        let h = *h;
                        let st = st.clone();
                        tokio::task::spawn_local(async move {
                            relay::relay_ws(st, h.conn, h.req, h.verified, h.remote, node).await;
                        });
                    }
                    ShardMsg::Link(h, room) => {
                        tokio::task::spawn_local(links::serve_handoff(st.clone(), *h, room));
                    }
                    ShardMsg::Agent(h) => {
                        tokio::task::spawn_local(agents::serve_handoff(st.clone(), *h));
                    }
                    ShardMsg::Exec(f) => f(&st),
                    ShardMsg::Relay(msgs) => {
                        st.shard.engine.borrow_mut().on_relay_batch(msgs, std::time::Instant::now());
                        st.pump_events();
                    }
                }
            }
        });
    }

    for (l, adv) in ice_tcp_listeners {
        let listener = tokio::net::TcpListener::from_std(l)?;
        let st = st.clone();
        tokio::task::spawn_local(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, remote)) => {
                        let Some(guard) = st.limiter.admit(remote.ip()) else { continue };
                        let _ = stream.set_nodelay(true);
                        let st = st.clone();
                        tokio::task::spawn_local(async move {
                            net::serve_ice_tcp(st, stream, remote, adv).await;
                            drop(guard);
                        });
                    }
                    Err(e) => {
                        tracing::warn!("ice-tcp accept: {e}");
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                }
            }
        });
    }

    // accept loops (SO_REUSEPORT: the kernel spreads connections over shards)
    let mut accepts = Vec::new();
    for l in listeners {
        let listener = tokio::net::TcpListener::from_std(l)?;
        let st = st.clone();
        let metrics = cfg.prometheus_port != 0 && listener.local_addr()?.port() == cfg.prometheus_port;
        let routes = net::routes(&st, metrics);
        let (idle, within) = (cfg.crabkit.http_idle_timeout, cfg.crabkit.http_request_timeout);
        let control = control.clone();
        accepts.push(tokio::task::spawn_local(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, remote)) => {
                        let Some(guard) = st.limiter.admit(remote.ip()) else { continue };
                        let _ = stream.set_nodelay(true);
                        let Ok(stream) = stream.into_std() else { continue };
                        let serving = control.spawn(net::serve_http(routes.clone(), stream, remote, idle, within));
                        tokio::task::spawn_local(async move {
                            let _ = serving.await;
                            drop(guard);
                        });
                    }
                    Err(e) => {
                        tracing::warn!("accept: {e}");
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                }
            }
        }));
    }
    for a in accepts {
        let _ = a.await;
    }
    Ok(())
}

fn crabkit_sfu_audio(cfg: &Config) -> crabkit_sfu::audio_level::AudioLevelConfig {
    crabkit_sfu::audio_level::AudioLevelConfig {
        active_level: cfg.audio.active_level,
        min_percentile: cfg.audio.min_percentile,
        update_interval_ms: cfg.audio.update_interval,
        smooth_intervals: cfg.audio.smooth_intervals,
    }
}

/// Best-effort primary outbound IPv4 (no packets are sent).
pub(crate) fn detect_ipv4() -> Option<IpAddr> {
    let s = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    s.connect(("8.8.8.8", 80)).ok()?;
    s.local_addr().ok().map(|a| a.ip()).filter(|ip| !ip.is_unspecified())
}
