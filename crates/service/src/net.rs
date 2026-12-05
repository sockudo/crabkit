//! Sockets, addresses and the HTTP router.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::rc::Rc;

use crabkit_config::Config;
use crabkit_http::{Conn, Method, ReadError, Request, Response};
use crabkit_proto as pb;
use socket2::{Domain, Protocol, Socket, Type};

use crate::ctx::ShardState;

/// Per shard: `(bind, advertised)` media socket addresses.
///
/// Each shard owns its own UDP port (`base + shard`), so ICE candidates route
/// media straight to the core that owns the room — no cross-core hop and no
/// shared socket. `rtc.udp_port: 7882` therefore means "7882..7882+N-1".
pub fn media_plan(cfg: &Config, shards: usize) -> io::Result<Vec<Vec<(SocketAddr, SocketAddr)>>> {
    let base = if cfg.rtc.udp_port.is_set() {
        cfg.rtc.udp_port.start
    } else if cfg.rtc.port_range_start > 0 {
        cfg.rtc.port_range_start
    } else {
        7882
    };
    if cfg.rtc.udp_port.is_set() && cfg.rtc.udp_port.end > cfg.rtc.udp_port.start {
        let n = usize::from(cfg.rtc.udp_port.end - cfg.rtc.udp_port.start) + 1;
        if n < shards {
            tracing::warn!("rtc.udp_port range has {n} ports for {shards} shards; using {base}..{}", base as usize + shards - 1);
        }
    }
    // advertised IPs
    let mut ips: Vec<(IpAddr, IpAddr)> = Vec::new(); // (bind, advertise)
    let external = cfg.rtc.node_ip.v4.or(cfg.rtc.node_ip.v6);
    if let Some(ext) = external {
        if is_local_ip(ext) {
            ips.push((ext, ext));
        } else {
            // 1:1 NAT: bind everything, advertise the external address
            ips.push((IpAddr::V4(Ipv4Addr::UNSPECIFIED), ext));
        }
    } else if let Some(ip) = crate::detect_ipv4() {
        ips.push((ip, ip));
    }
    let loopback_ok = !ips.iter().any(|(b, _)| b.is_unspecified());
    if (cfg.rtc.enable_loopback_candidate || cfg.development) && loopback_ok {
        ips.push((IpAddr::V4(Ipv4Addr::LOCALHOST), IpAddr::V4(Ipv4Addr::LOCALHOST)));
    }
    if ips.is_empty() {
        ips.push((IpAddr::V4(Ipv4Addr::LOCALHOST), IpAddr::V4(Ipv4Addr::LOCALHOST)));
    }
    Ok((0..shards)
        .map(|i| {
            let port = base + i as u16;
            ips.iter().map(|(b, a)| (SocketAddr::new(*b, port), SocketAddr::new(*a, port))).collect()
        })
        .collect())
}

fn is_local_ip(ip: IpAddr) -> bool {
    std::net::UdpSocket::bind(SocketAddr::new(ip, 0)).is_ok()
}

/// Fail like any other server if `addr` is taken. Shards share ports with
/// SO_REUSEPORT, which would otherwise let a second process (same user) bind
/// the same port and silently take part of its connections: a socket without
/// SO_REUSEPORT cannot bind next to one.
///
/// A crabkit that just exited still holds its sockets for a moment (io_uring
/// releases the files of in-flight operations asynchronously), so a busy
/// port is re-checked for up to two seconds before giving up.
pub fn ensure_free(addr: SocketAddr, udp: bool) -> io::Result<()> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        match port_state(addr, udp)? {
            true => return Ok(()),
            false if std::time::Instant::now() >= deadline => {
                let proto = if udp { "udp" } else { "tcp" };
                return Err(io::Error::new(io::ErrorKind::AddrInUse, format!("listen {proto} {addr}: bind: address already in use")));
            }
            false => std::thread::sleep(std::time::Duration::from_millis(50)),
        }
    }
}

/// Whether `addr` can be taken (false: something holds it).
fn port_state(addr: SocketAddr, udp: bool) -> io::Result<bool> {
    let ty = if udp { Type::DGRAM } else { Type::STREAM };
    let s = Socket::new(Domain::for_address(addr), ty, None)?;
    if addr.is_ipv6() {
        s.set_only_v6(false)?;
    }
    if !udp {
        s.set_reuse_address(true)?;
    }
    match s.bind(&addr.into()) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::AddrInUse && udp => Ok(false),
        // TCP: connections of a process that just exited still hold the port
        // until they finish closing; only a live listener is a conflict
        Err(e) if e.kind() == io::ErrorKind::AddrInUse => {
            let mut probe = addr;
            if probe.ip().is_unspecified() {
                probe.set_ip(if addr.is_ipv6() { IpAddr::V6(Ipv6Addr::LOCALHOST) } else { IpAddr::V4(Ipv4Addr::LOCALHOST) });
            }
            Ok(std::net::TcpStream::connect_timeout(&probe, std::time::Duration::from_millis(300)).is_err())
        }
        Err(e) => Err(e),
    }
}

/// One SO_REUSEPORT listener per bind address, per shard. On Linux the kernel
/// spreads connections over the shards' listeners; macOS concentrates them on
/// one shard, and cross-shard handoff (`ShardMsg::Signal` etc.) keeps
/// signaling correct, at the cost of that shard doing all the accepting.
pub fn bind_listeners(cfg: &Config, shards: usize) -> io::Result<Vec<Vec<std::net::TcpListener>>> {
    let addrs: Vec<IpAddr> = if cfg.bind_addresses.is_empty() {
        vec![IpAddr::V6(Ipv6Addr::UNSPECIFIED)]
    } else {
        cfg.bind_addresses.iter().filter_map(|a| a.parse().ok()).collect()
    };
    for ip in &addrs {
        match ensure_free(SocketAddr::new(*ip, cfg.port), false) {
            Err(e) if e.kind() == io::ErrorKind::AddrInUse => return Err(e),
            // dual-stack unavailable: the v4 fallback below is checked
            Err(_) if ip.is_unspecified() && ip.is_ipv6() => {
                ensure_free(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), cfg.port), false)?
            }
            r => r?,
        }
    }
    let mut out = Vec::with_capacity(shards);
    for _ in 0..shards {
        let mut ls = Vec::new();
        for ip in &addrs {
            let addr = SocketAddr::new(*ip, cfg.port);
            match listener(addr) {
                Ok(l) => ls.push(l),
                // dual-stack unavailable: fall back to IPv4 any
                Err(_) if ip.is_unspecified() && ip.is_ipv6() => {
                    ls.push(listener(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), cfg.port))?)
                }
                Err(e) => return Err(io::Error::new(e.kind(), format!("bind {addr}: {e}"))),
            }
        }
        out.push(ls);
    }
    Ok(out)
}

fn listener(addr: SocketAddr) -> io::Result<std::net::TcpListener> {
    let s = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    if addr.is_ipv6() {
        s.set_only_v6(false)?;
    }
    s.set_reuse_address(true)?;
    s.set_reuse_port(true)?;
    s.set_nonblocking(true)?;
    s.bind(&addr.into())?;
    s.listen(4096)?;
    Ok(s.into())
}

pub const DEFAULT_STUN_SERVERS: &[&str] = &["stun.l.google.com:19302", "stun1.l.google.com:19302"];

/// ICE servers advertised in JoinResponse.
/// Node-wide ICE servers. `turn_udp`: the embedded TURN serves UDP, which
/// doubles as STUN (no public STUN fallback then, like LiveKit).
pub fn ice_servers(cfg: &Config, turn_udp: bool) -> Vec<pb::IceServer> {
    let mut out = Vec::new();
    for t in &cfg.rtc.turn_servers {
        let scheme = if t.protocol.eq_ignore_ascii_case("tls") { "turns" } else { "turn" };
        let transport = if t.protocol.eq_ignore_ascii_case("udp") { "udp" } else { "tcp" };
        out.push(pb::IceServer {
            urls: vec![format!("{scheme}:{}:{}?transport={transport}", t.host, t.port)],
            username: t.username.clone(),
            credential: t.credential.clone(),
        });
    }
    // LiveKit (mediatransportutil) falls back to public STUN when nothing else
    // provides one. Besides NAT discovery on the client, the server-reflexive
    // candidate it gathers makes pion run an early check round and nominate
    // the pair immediately instead of on its next 200 ms tick.
    let stun: Vec<String> = if cfg.rtc.stun_servers.is_empty() {
        DEFAULT_STUN_SERVERS.iter().map(|s| (*s).to_owned()).collect()
    } else {
        cfg.rtc.stun_servers.clone()
    };
    if (cfg.rtc.turn_servers.is_empty() && !turn_udp) || !cfg.rtc.stun_servers.is_empty() {
        out.push(pb::IceServer { urls: stun.iter().map(|s| format!("stun:{s}")).collect(), ..Default::default() });
    }
    out
}

fn cors(mut r: Response, req: &Request) -> Response {
    let origin = req.header("origin").unwrap_or("*").to_owned();
    r.headers.push(("access-control-allow-origin", origin));
    r.headers.push(("access-control-expose-headers", "*".into()));
    r
}

/// 200 when this node should receive new sessions, 503 with the reason otherwise.
fn readiness(st: &ShardState) -> Response {
    use std::sync::atomic::Ordering;
    let svc = &st.svc;
    if svc.draining.load(Ordering::Acquire) {
        return Response::text(503, "draining");
    }
    if st.redis.is_some() {
        let last = svc.last_heartbeat.load(Ordering::Acquire);
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs() as i64);
        if last == 0 {
            return Response::text(503, "not registered with the cluster yet");
        }
        if now - last > svc.config.crabkit.node_dead_after.as_secs() as i64 {
            return Response::text(503, "cluster heartbeat failing (redis)");
        }
    }
    Response::text(200, "OK")
}

/// Serve HTTP/1.1 requests on one connection.
pub async fn serve_http(st: Rc<ShardState>, stream: compio::net::TcpStream, remote: SocketAddr) {
    let prom_port = st.svc.config.prometheus_port;
    let is_metrics_port = prom_port != 0 && stream.local_addr().is_ok_and(|a| a.port() == prom_port);
    let mut conn = Conn::new(stream);
    let max_body = st.svc.config.limit.max_api_request_body_size;
    let (idle, within) = (st.svc.config.crabkit.http_idle_timeout, st.svc.config.crabkit.http_request_timeout);
    loop {
        let req = match conn.read_request_timed(max_body, idle, within).await {
            Ok(Some(r)) => r,
            Ok(None) | Err(ReadError::Io(_)) => return,
            Err(ReadError::Bad(code)) => {
                let _ = conn.write_response(&Response::text(code, crabkit_http::status_text(code)), false).await;
                return;
            }
        };
        let path = req.path.strip_prefix('/').map_or(req.path.as_str(), |p| if p.starts_with('/') { p } else { &req.path });
        let path = path.trim_end_matches('/').to_owned();
        let keep_alive = !req.close;
        if req.method == Method::Options {
            let mut r = Response::new(204)
                .header("access-control-allow-methods", "OPTIONS, HEAD, GET, POST, PATCH, DELETE")
                .header("access-control-allow-headers", req.header("access-control-request-headers").unwrap_or("*").to_owned())
                .header("access-control-max-age", "86400");
            r = cors(r, &req);
            if conn.write_response(&r, keep_alive).await.is_err() || !keep_alive {
                return;
            }
            continue;
        }
        let resp = match path.as_str() {
            "/rtc" | "/rtc/v1" => {
                crate::rtc::handle(st, conn, req, remote).await;
                return;
            }
            "/agent" => {
                crate::agents::handle(st, conn, req, remote).await;
                return;
            }
            crate::links::PATH if !is_metrics_port => {
                crate::links::handle(st, conn, req, remote).await;
                return;
            }
            "/rtc/validate" | "/rtc/v1/validate" => crate::rtc::validate_endpoint(&st, &req, remote).await,
            p if !is_metrics_port && (p == crate::whip::PATH || p.starts_with("/whip/v1/")) => {
                crate::whip::handle(&st, &req, remote).await
            }
            "" | "/" | "/healthz" => Response::text(200, "OK"),
            // readiness (Kubernetes, load balancers): not while draining, nor
            // while this node cannot reach the cluster
            "/readyz" => readiness(&st),
            "/metrics" if is_metrics_port => crate::metrics::render(&st).await,
            _ if is_metrics_port => Response::text(404, "404 page not found"),
            p if p.starts_with("/twirp/livekit.RoomService/")
                || p.starts_with("/twirp/livekit.AgentDispatchService/")
                || p.starts_with("/twirp/livekit.Egress/")
                || p.starts_with("/twirp/livekit.Ingress/")
                || p.starts_with("/twirp/livekit.SIP/") =>
            {
                crate::twirp::handle(&st, &req).await
            }
            p if p.starts_with("/twirp/") => Response::bytes(
                404,
                "application/json",
                br#"{"code":"bad_route","msg":"service not found"}"#.to_vec(),
            ),
            _ => Response::text(404, "404 page not found"),
        };
        let resp = cors(resp, &req);
        if conn.write_response(&resp, keep_alive).await.is_err() || !keep_alive {
            return;
        }
    }
}

/// ICE-TCP (RFC 4571 framing): one task per accepted connection.
pub async fn serve_ice_tcp(st: Rc<ShardState>, stream: compio::net::TcpStream, remote: SocketAddr, local: SocketAddr) {
    use compio::BufResult;
    use compio::io::{AsyncReadExt, AsyncWriteExt};
    const MAX_FRAME: usize = 65_535;
    // ICE consent checks run every few seconds on a live connection; the
    // first frame must come quickly so unauthenticated sockets don't linger
    const FIRST_FRAME: std::time::Duration = std::time::Duration::from_secs(5);
    const IDLE: std::time::Duration = std::time::Duration::from_secs(30);

    let queue = st.shard.engine.borrow_mut().tcp_open(local, remote);
    let writer = {
        let stream = stream.clone();
        let queue = queue.clone();
        compio::runtime::spawn(async move {
            let mut batch = Vec::new();
            let mut out = Vec::with_capacity(16 * 1024);
            while queue.drain_into(&mut batch).await {
                out.clear();
                for f in batch.drain(..) {
                    out.extend_from_slice(&f);
                }
                let BufResult(res, b) = (&stream).write_all(std::mem::take(&mut out)).await;
                out = b;
                if res.is_err() {
                    return;
                }
            }
        })
    };
    // grown on demand: an idle or hostile connection costs ~2 KiB, not 64
    let mut buf: Vec<u8> = Vec::with_capacity(2048);
    let mut pos = 0usize;
    let mut seen_frame = false;
    loop {
        // hand every complete frame to the engine
        while buf.len() - pos >= 2 {
            let len = u16::from_be_bytes([buf[pos], buf[pos + 1]]) as usize;
            if buf.len() - pos < 2 + len {
                break;
            }
            let frame = &buf[pos + 2..pos + 2 + len];
            st.shard.engine.borrow_mut().on_tcp_frame(std::time::Instant::now(), local, remote, frame);
            seen_frame = true;
            pos += 2 + len;
        }
        if pos > 0 {
            buf.drain(..pos);
            pos = 0;
        }
        let need = match buf.len() {
            n if n >= 2 => 2 + u16::from_be_bytes([buf[0], buf[1]]) as usize,
            _ => 2048,
        };
        buf.reserve(need.clamp(2048, MAX_FRAME + 2).saturating_sub(buf.len()));
        let idle = if seen_frame { IDLE } else { FIRST_FRAME };
        let Ok(BufResult(res, b)) = compio::time::timeout(idle, (&stream).append(std::mem::take(&mut buf))).await else {
            break;
        };
        buf = b;
        match res {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
    }
    st.shard.engine.borrow_mut().tcp_closed(local, remote);
    let _ = writer.await;
}

/// `(bind, advertised)` ICE-TCP addresses for one shard.
pub fn ice_tcp_plan(cfg: &Config, media: &[(SocketAddr, SocketAddr)], shard: usize) -> Vec<(SocketAddr, SocketAddr)> {
    if cfg.rtc.tcp_port == 0 {
        return Vec::new();
    }
    let port = cfg.rtc.tcp_port + shard as u16;
    media.iter().map(|(b, a)| (SocketAddr::new(b.ip(), port), SocketAddr::new(a.ip(), port))).collect()
}

pub fn ice_tcp_listener(addr: SocketAddr) -> io::Result<std::net::TcpListener> {
    ensure_free(addr, false)?;
    listener(addr)
}

/// A listener every shard binds (TURN over TLS); check with [`ensure_free`] once first.
pub fn shared_tcp_listener(addr: SocketAddr) -> io::Result<std::net::TcpListener> {
    listener(addr)
}
