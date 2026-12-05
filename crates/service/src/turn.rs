//! Embedded TURN: per-shard I/O around the sans-IO [`crabkit_turn::Server`].
//!
//! Every shard binds the TURN UDP port (and TLS/TCP port) with
//! `SO_REUSEPORT`, and the shards share nothing: credentials and nonces are
//! stateless, relay ports come from a per-shard slice of the relay range. On
//! Linux the kernel spreads clients over the shards and keeps each client
//! 5-tuple on one shard. macOS concentrates the traffic on one shard's
//! socket, so TURN allocations are served by that shard and their relays use
//! only its slice of the relay port range.

use std::cell::{Cell, RefCell};
use std::io;
use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use compio::BufResult;
use compio::io::{AsyncRead, AsyncWriteExt};
use crabkit_proto as pb;
use crabkit_rtc::queue::LocalQueue;
use crabkit_turn::{Client, ClientAction, RelayId, Server, Transport};
use rustc_hash::FxHashMap;

/// TURN over TCP/TLS: time allowed for the handshake and first STUN message,
/// and the longest silence afterwards (allocations last 10 minutes).
const STREAM_FIRST_FRAME: Duration = Duration::from_secs(10);
const STREAM_IDLE: Duration = Duration::from_secs(11 * 60);
const MAX_FRAME: usize = 65_535 + 4;
const BIND_RETRIES: usize = 50;

/// Node-wide TURN settings shared by all shards.
#[derive(Debug, Clone)]
pub struct TurnShared {
    pub server: crabkit_turn::Config,
    /// `turn:` URLs (UDP), one per node IP
    pub udp_urls: Vec<String>,
    /// `turns:` URL, if TLS is served
    pub tls_url: Option<String>,
    pub tls: Option<Arc<rustls::ServerConfig>>,
    pub udp_binds: Vec<SocketAddr>,
    pub tls_binds: Vec<SocketAddr>,
    /// relay sockets: bind IP and the address clients are told
    pub relay_bind: IpAddr,
    pub relay_advertised: Option<IpAddr>,
    pub relay_advertised_v6: Option<IpAddr>,
    pub relay_range: (u16, u16),
}

impl TurnShared {
    /// The `IceServer` entry handing out TURN credentials to `identity`.
    pub fn ice_server(&self, api_key: &str, identity: &str, tls_only: bool) -> Option<pb::IceServer> {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs());
        let (username, credential) = self.server.credentials.issue(api_key, identity, now)?;
        let mut urls: Vec<String> = if tls_only { Vec::new() } else { self.udp_urls.clone() };
        urls.extend(self.tls_url.clone());
        (!urls.is_empty()).then_some(pb::IceServer { urls, username, credential })
    }
}

struct Relay {
    sock: Rc<UdpSocket>,
    // dropping the handle cancels the relay loop
    _task: compio::runtime::JoinHandle<()>,
}

/// One shard's TURN server and its sockets.
pub struct TurnShard {
    server: RefCell<Server>,
    shared: Arc<TurnShared>,
    /// listening UDP sockets (send side), by local address
    listeners: Vec<(SocketAddr, Rc<UdpSocket>)>,
    relays: RefCell<FxHashMap<RelayId, Relay>>,
    streams: RefCell<FxHashMap<u64, LocalQueue<Vec<u8>>>>,
    next_conn: Cell<u64>,
    ports: (u16, u16),
    next_port: Cell<u16>,
}

fn udp_socket(addr: SocketAddr, reuse_port: bool) -> io::Result<UdpSocket> {
    crabkit_rtc::udp::bind_media_socket(addr, reuse_port)
}

impl TurnShard {
    /// Bind this shard's TURN sockets and start serving.
    pub fn start(
        shared: Arc<TurnShared>,
        shard: usize,
        shards: usize,
        limiter: Rc<crate::limits::ConnLimiter>,
    ) -> io::Result<Rc<Self>> {
        // this shard's slice of the relay port range
        let (lo, hi) = shared.relay_range;
        let span = (u32::from(hi) - u32::from(lo) + 1) / shards.max(1) as u32;
        let start = lo + (span * shard as u32) as u16;
        let end = if shard + 1 == shards { hi } else { start + span.max(1) as u16 - 1 };
        let mut listeners = Vec::new();
        let mut recv = Vec::new();
        for addr in &shared.udp_binds {
            let sock = udp_socket(*addr, true)?;
            let local = sock.local_addr()?;
            recv.push((local, sock.try_clone()?));
            listeners.push((local, Rc::new(sock)));
        }
        let tls_listeners: Vec<std::net::TcpListener> =
            shared.tls_binds.iter().map(|a| crate::net::shared_tcp_listener(*a)).collect::<io::Result<_>>()?;
        let turn = Rc::new(Self {
            server: RefCell::new(Server::new(shared.server.clone())),
            shared,
            listeners,
            relays: RefCell::default(),
            streams: RefCell::default(),
            next_conn: Cell::new(0),
            ports: (start, end),
            next_port: Cell::new(start + fastrand::u16(..=(end - start))),
        });
        for (local, sock) in recv {
            let turn = turn.clone();
            let sock = compio::net::UdpSocket::from_std(sock)?;
            compio::runtime::spawn(async move { turn.serve_udp(sock, local).await }).detach();
        }
        for l in tls_listeners {
            let turn = turn.clone();
            let l = compio::net::TcpListener::from_std(l)?;
            let limiter = limiter.clone();
            compio::runtime::spawn(async move {
                loop {
                    match l.accept().await {
                        Ok((stream, remote)) => {
                            let Some(guard) = limiter.admit(remote.ip()) else { continue };
                            let turn = turn.clone();
                            compio::runtime::spawn(async move {
                                turn.serve_stream(stream, remote).await;
                                drop(guard);
                            })
                            .detach();
                        }
                        Err(e) => {
                            // EMFILE and friends: back off instead of spinning the core
                            tracing::warn!("turn accept: {e}");
                            compio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }
            })
            .detach();
        }
        let ticker = turn.clone();
        compio::runtime::spawn(async move {
            loop {
                compio::time::sleep(Duration::from_secs(1)).await;
                let closed = ticker.server.borrow_mut().tick(Instant::now());
                let mut relays = ticker.relays.borrow_mut();
                for id in closed {
                    relays.remove(&id);
                }
            }
        })
        .detach();
        Ok(turn)
    }

    fn send_client(&self, client: Client, data: &[u8]) {
        match client.transport {
            Transport::Udp => {
                if let Some((_, s)) = self.listeners.iter().find(|(l, _)| *l == client.local) {
                    let _ = s.send_to(data, client.remote);
                }
            }
            Transport::Stream(id) => {
                if let Some(q) = self.streams.borrow().get(&id) {
                    q.push(data.to_vec());
                }
            }
        }
    }

    fn act(self: &Rc<Self>, client: Client, action: ClientAction<'_>) {
        match action {
            ClientAction::None => {}
            ClientAction::Reply(b) => self.send_client(client, &b),
            ClientAction::Relay { relay, peer, data } => {
                if let Some(r) = self.relays.borrow().get(&relay) {
                    let _ = r.sock.send_to(data, peer);
                }
            }
            ClientAction::Allocate { relay, ipv6 } => {
                let addr = self.bind_relay(relay, ipv6);
                if let Some((to, reply)) = self.server.borrow_mut().relay_ready(relay, addr, Instant::now()) {
                    self.send_client(to, &reply);
                }
            }
        }
    }

    /// Bind a relay socket from this shard's port slice and start relaying.
    fn bind_relay(self: &Rc<Self>, id: RelayId, ipv6: bool) -> Option<SocketAddr> {
        let advertised = if ipv6 { self.shared.relay_advertised_v6 } else { self.shared.relay_advertised }?;
        let bind_ip = if ipv6 && self.shared.relay_bind.is_ipv4() {
            IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED)
        } else {
            self.shared.relay_bind
        };
        let (lo, hi) = self.ports;
        let n = u32::from(hi - lo) + 1;
        for _ in 0..BIND_RETRIES.min(n as usize) {
            let port = self.next_port.get();
            self.next_port.set(if port >= hi { lo } else { port + 1 });
            let Ok(sock) = udp_socket(SocketAddr::new(bind_ip, port), false) else { continue };
            let recv = compio::net::UdpSocket::from_std(sock.try_clone().ok()?).ok()?;
            let sock = Rc::new(sock);
            let turn = self.clone();
            let task = compio::runtime::spawn(async move {
                let mut buf = Vec::with_capacity(MAX_FRAME);
                let mut out = Vec::with_capacity(MAX_FRAME + 64);
                loop {
                    let BufResult(res, b) = recv.recv_from(buf).await;
                    buf = b;
                    if let Ok((n, peer)) = res {
                        let client = turn.server.borrow().on_peer(id, peer, &buf[..n], Instant::now(), &mut out);
                        if let Some(c) = client {
                            turn.send_client(c, &out);
                        }
                    }
                    buf.clear();
                }
            });
            self.relays.borrow_mut().insert(id, Relay { sock, _task: task });
            return Some(SocketAddr::new(advertised, port));
        }
        tracing::warn!(ports = ?self.ports, "TURN relay ports exhausted");
        None
    }

    async fn serve_udp(self: Rc<Self>, sock: compio::net::UdpSocket, local: SocketAddr) {
        let mut buf = Vec::with_capacity(MAX_FRAME);
        loop {
            let BufResult(res, b) = sock.recv_from(buf).await;
            buf = b;
            if let Ok((n, remote)) = res {
                let client = Client { transport: Transport::Udp, local, remote };
                let action = self.server.borrow_mut().on_client(client, &buf[..n], Instant::now());
                self.act(client, action);
            }
            buf.clear();
        }
    }

    async fn serve_stream(self: Rc<Self>, stream: compio::net::TcpStream, remote: SocketAddr) {
        let Ok(local) = stream.local_addr() else { return };
        let _ = stream.set_nodelay(true);
        // TLS is driven sans-IO so reading and writing stay independent
        let tls = match &self.shared.tls {
            Some(cfg) => match rustls::ServerConnection::new(cfg.clone()) {
                Ok(c) => Some(Rc::new(RefCell::new(c))),
                Err(e) => {
                    tracing::debug!(%remote, "TURN TLS: {e}");
                    return;
                }
            },
            None => None,
        };
        let id = self.next_conn.get();
        self.next_conn.set(id + 1);
        let client = Client { transport: Transport::Stream(id), local, remote };
        // plaintext frames to send; an empty item just wakes the writer to
        // flush pending TLS records (handshake, alerts)
        // bounded: a client that stops reading loses frames instead of
        // growing this queue without limit
        let queue: LocalQueue<Vec<u8>> = LocalQueue::media(crabkit_rtc::queue::MEDIA_QUEUE_MAX_BYTES);
        self.streams.borrow_mut().insert(id, queue.clone());
        let writer = {
            let queue = queue.clone();
            let stream = stream.clone();
            let tls = tls.clone();
            compio::runtime::spawn(async move {
                let mut batch = Vec::new();
                let mut out = Vec::with_capacity(16 * 1024);
                while queue.drain_into(&mut batch).await {
                    out.clear();
                    match &tls {
                        None => batch.drain(..).for_each(|f| out.extend_from_slice(&f)),
                        Some(c) => {
                            let mut c = c.borrow_mut();
                            for f in batch.drain(..) {
                                if !f.is_empty() && std::io::Write::write_all(&mut c.writer(), &f).is_err() {
                                    return;
                                }
                            }
                            while c.wants_write() {
                                if c.write_tls(&mut out).is_err() {
                                    return;
                                }
                            }
                        }
                    }
                    if out.is_empty() {
                        continue;
                    }
                    let BufResult(res, b) = (&stream).write_all(std::mem::take(&mut out)).await;
                    out = b;
                    if res.is_err() {
                        return;
                    }
                }
            })
        };
        let mut raw: Vec<u8> = Vec::with_capacity(MAX_FRAME);
        let mut buf: Vec<u8> = Vec::with_capacity(2 * MAX_FRAME);
        let mut seen_frame = false;
        'conn: loop {
            // hand every complete STUN message / ChannelData frame to the server
            let mut pos = 0;
            while buf.len() - pos >= 4 {
                let b = &buf[pos..];
                let len = u16::from_be_bytes([b[2], b[3]]) as usize;
                let frame = match b[0] >> 6 {
                    0 => 20 + len,
                    1 => (4 + len).div_ceil(4) * 4,
                    _ => break 'conn, // neither STUN nor ChannelData
                };
                if b.len() < frame {
                    break;
                }
                seen_frame = true;
                let action = self.server.borrow_mut().on_client(client, &b[..frame], Instant::now());
                self.act(client, action);
                pos += frame;
            }
            buf.drain(..pos);
            if buf.len() > 2 * MAX_FRAME {
                break;
            }
            raw.clear();
            raw.reserve(MAX_FRAME);
            // the TLS handshake and first Allocate must come quickly; after
            // that, clients refresh allocations at least every 10 minutes
            let idle = if seen_frame { STREAM_IDLE } else { STREAM_FIRST_FRAME };
            let Ok(BufResult(res, b)) = compio::time::timeout(idle, (&stream).read(std::mem::take(&mut raw))).await else {
                break;
            };
            raw = b;
            match res {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
            match &tls {
                None => buf.extend_from_slice(&raw),
                Some(c) => {
                    let mut c = c.borrow_mut();
                    let mut rd = &raw[..];
                    while !rd.is_empty() {
                        if c.read_tls(&mut rd).is_err() {
                            break 'conn;
                        }
                        if let Err(e) = c.process_new_packets() {
                            tracing::debug!(%remote, "TURN TLS: {e}");
                            queue.push(Vec::new()); // let the alert out
                            break 'conn;
                        }
                    }
                    let mut tmp = [0u8; 16 * 1024];
                    loop {
                        match std::io::Read::read(&mut c.reader(), &mut tmp) {
                            Ok(0) => break 'conn, // close_notify
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                            Err(_) => break, // WouldBlock: no more plaintext yet
                        }
                    }
                    if c.wants_write() {
                        queue.push(Vec::new());
                    }
                }
            }
        }
        queue.close();
        self.streams.borrow_mut().remove(&id);
        if let Some(relay) = self.server.borrow_mut().client_closed(client) {
            self.relays.borrow_mut().remove(&relay);
        }
        let _ = writer.await;
    }
}

fn other(msg: impl Into<String>) -> io::Error {
    io::Error::other(msg.into())
}

/// Build the node's TURN settings from config (`None` when disabled).
pub fn plan(
    cfg: &crabkit_config::Config,
    media: &[Vec<(SocketAddr, SocketAddr)>],
    secrets: &std::collections::HashMap<String, String>,
) -> io::Result<Option<TurnShared>> {
    let t = &cfg.turn;
    if !t.enabled {
        return Ok(None);
    }
    if t.udp_port == 0 && t.tls_port == 0 {
        return Err(other("invalid TURN ports"));
    }
    if t.tls_port > 0 && t.domain.is_empty() {
        return Err(other("TURN domain required"));
    }
    let tls = if t.tls_port > 0 && !t.external_tls { Some(load_tls(&t.cert_file, &t.key_file)?) } else { None };

    let mut advertised: Vec<IpAddr> = Vec::new();
    for (_, a) in media.iter().flatten() {
        if !advertised.contains(&a.ip()) {
            advertised.push(a.ip());
        }
    }
    // the media sockets are reachable at every advertised and bound address;
    // with a wildcard bind that is every interface address
    let mut local_ips = advertised.clone();
    let wildcard = media.iter().flatten().any(|(b, _)| b.ip().is_unspecified());
    for ip in media.iter().flatten().map(|(b, _)| b.ip()).chain(if wildcard { interface_ips() } else { Vec::new() }) {
        if !ip.is_unspecified() && !local_ips.contains(&ip) {
            local_ips.push(ip);
        }
    }
    let ports = media.iter().flatten().map(|(_, a)| a.port());
    let media_ports = match (ports.clone().min(), ports.max()) {
        (Some(lo), Some(hi)) => vec![(lo, hi)],
        _ => Vec::new(),
    };

    let binds: Vec<IpAddr> = t
        .bind_addresses
        .iter()
        .map(|a| a.parse::<IpAddr>().map_err(|e| other(format!("turn.bind_addresses {a:?}: {e}"))))
        .collect::<io::Result<_>>()?;
    let binds = if binds.is_empty() { vec![IpAddr::from([0, 0, 0, 0])] } else { binds };
    let udp_urls = if t.udp_port > 0 {
        advertised.iter().map(|ip| format!("turn:{}?transport=udp", SocketAddr::new(*ip, t.udp_port))).collect()
    } else {
        Vec::new()
    };
    // LiveKit always advertises :443 (a TLS load balancer in front); when we
    // terminate TLS ourselves the configured port is the one that answers
    let tls_url = (t.tls_port > 0)
        .then(|| format!("turns:{}:{}?transport=tcp", t.domain, if t.external_tls { 443 } else { t.tls_port }));
    let mut nonce_key = [0u8; 32];
    aws_lc_rs::rand::fill(&mut nonce_key).map_err(|_| other("rng"))?;
    let relay_range = if t.relay_range_start == 0 || t.relay_range_end == 0 || t.relay_range_end < t.relay_range_start {
        (30000, 40000)
    } else {
        (t.relay_range_start, t.relay_range_end)
    };
    tracing::info!(udp = t.udp_port, tls = t.tls_port, ?relay_range, ?local_ips, ?media_ports, "starting embedded TURN");
    Ok(Some(TurnShared {
        server: crabkit_turn::Config {
            realm: crabkit_turn::REALM.into(),
            credentials: crabkit_turn::Credentials::new(secrets.clone(), u64::from(t.ttl_seconds)),
            nonce_key,
            policy: crabkit_turn::RelayPolicy { local_ips, media_ports },
            max_allocations_per_user: 12,
        },
        udp_urls,
        tls_url,
        tls,
        udp_binds: if t.udp_port > 0 { binds.iter().map(|ip| SocketAddr::new(*ip, t.udp_port)).collect() } else { Vec::new() },
        tls_binds: if t.tls_port > 0 { binds.iter().map(|ip| SocketAddr::new(*ip, t.tls_port)).collect() } else { Vec::new() },
        relay_bind: binds[0],
        relay_advertised: advertised.iter().copied().find(IpAddr::is_ipv4),
        relay_advertised_v6: advertised.iter().copied().find(IpAddr::is_ipv6),
        relay_range,
    }))
}

fn load_tls(cert: &str, key: &str) -> io::Result<Arc<rustls::ServerConfig>> {
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    if cert.is_empty() || key.is_empty() {
        return Err(other("TURN tls cert required (turn.cert_file / turn.key_file, or turn.external_tls)"));
    }
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert)
        .and_then(|it| it.collect())
        .map_err(|e| other(format!("turn.cert_file: {e}")))?;
    let key = PrivateKeyDer::from_pem_file(key).map_err(|e| other(format!("turn.key_file: {e}")))?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| other(e.to_string()))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| other(format!("TURN tls: {e}")))?;
    Ok(Arc::new(cfg))
}

/// Addresses of every local interface.
fn interface_ips() -> Vec<IpAddr> {
    let mut out = Vec::new();
    // SAFETY: getifaddrs/freeifaddrs pair; entries are read while the list is alive.
    unsafe {
        let mut list: *mut libc::ifaddrs = std::ptr::null_mut();
        if libc::getifaddrs(&mut list) != 0 {
            return out;
        }
        let mut cur = list;
        while !cur.is_null() {
            let addr = (*cur).ifa_addr;
            if !addr.is_null() {
                match i32::from((*addr).sa_family) {
                    libc::AF_INET => {
                        let sin = &*(addr as *const libc::sockaddr_in);
                        out.push(IpAddr::from(u32::from_be(sin.sin_addr.s_addr).to_be_bytes()));
                    }
                    libc::AF_INET6 => {
                        let sin6 = &*(addr as *const libc::sockaddr_in6);
                        out.push(IpAddr::from(sin6.sin6_addr.s6_addr));
                    }
                    _ => {}
                }
            }
            cur = (*cur).ifa_next;
        }
        libc::freeifaddrs(list);
    }
    out
}
