//! One pipelined connection to one Redis server.
//!
//! The handshake upgrades to RESP3 with `HELLO 3` (authenticating in the same
//! round trip) and falls back to RESP2 `AUTH`/`SELECT` on servers without
//! `HELLO`. Replies are always parsed with the RESP3 decoder, which also
//! accepts RESP2. Out-of-band RESP3 pushes are skipped.

use std::collections::VecDeque;
use std::time::Duration;

use compio::BufResult;
use compio::io::{AsyncReadExt, AsyncWriteExt};
use compio::net::TcpStream;
use crossfire::mpsc::List;
use crossfire::oneshot::TxOneshot;
use crossfire::{AsyncRx, MTx};
use redis_protocol::resp3::decode::complete::decode;

use crate::value::{Value, is_push};
use crate::{Error, Options, encode};

/// Deadline for TCP connect plus the HELLO/AUTH/SELECT handshake.
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
/// Deadline for one pipelined batch to be written and fully answered. crabkit
/// issues no blocking commands (BLPOP, XREAD BLOCK, WAIT) on these
/// connections, so a reply that takes longer means a stalled server or a
/// half-open connection: fail the batch and reconnect instead of hanging
/// every caller (room routing, heartbeats) forever.
pub(crate) const COMMAND_TIMEOUT: Duration = Duration::from_secs(2);
const BACKOFF_MIN: Duration = Duration::from_millis(100);
const BACKOFF_MAX: Duration = Duration::from_secs(5);

/// Full-jitter backoff: a random delay in `[d/2, d]`, so a fleet of nodes
/// that lost Redis together does not reconnect in lockstep.
pub(crate) fn jitter(d: Duration) -> Duration {
    let ms = d.as_millis().max(2) as u64;
    Duration::from_millis(fastrand::u64(ms / 2..=ms))
}

/// TCP keepalive so a peer that vanished (failover, network partition) is
/// detected in ~25s even on an idle connection.
pub(crate) fn set_keepalive(stream: &TcpStream) {
    use socket2::{SockRef, TcpKeepalive};
    // idle time: TCP_KEEPIDLE on Linux, TCP_KEEPALIVE on macOS (socket2 picks)
    let keepalive = TcpKeepalive::new().with_time(Duration::from_secs(10));
    // probe interval and count, on the targets where socket2 offers them
    #[cfg(any(
        target_os = "android",
        target_os = "dragonfly",
        target_os = "freebsd",
        target_os = "fuchsia",
        target_os = "illumos",
        target_os = "ios",
        target_os = "visionos",
        target_os = "linux",
        target_os = "macos",
        target_os = "netbsd",
        target_os = "tvos",
        target_os = "watchos",
        target_os = "cygwin",
        target_os = "nuttx",
    ))]
    let keepalive = keepalive.with_interval(Duration::from_secs(5)).with_retries(3);
    // also sets SO_KEEPALIVE; best effort, like the setsockopt calls it replaces
    let _ = SockRef::from(stream).set_tcp_keepalive(&keepalive);
}

/// One or more encoded commands written back-to-back (no other command can
/// interleave) and their replies, in order.
pub(crate) struct Req {
    pub cmd: Vec<u8>,
    pub n: usize,
    pub reply: TxOneshot<Result<Vec<Value>, Error>>,
}

/// Protocol in use on a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    Resp2,
    Resp3,
}

/// Handle to a connection driver task (cheap to clone).
#[derive(Clone)]
pub struct Conn {
    tx: MTx<List<Req>>,
}

impl Conn {
    /// Spawn a driver for `address` on the current runtime.
    pub fn spawn(address: String, opts: Options) -> Self {
        let (tx, rx) = crossfire::mpsc::unbounded_async::<Req>();
        compio::runtime::spawn(driver(address, opts, rx)).detach();
        Self { tx }
    }

    /// Send `n` already encoded commands atomically; returns their replies.
    pub async fn raw(&self, cmd: Vec<u8>, n: usize) -> Result<Vec<Value>, Error> {
        let (reply, rx) = crossfire::oneshot::oneshot();
        self.tx.send(Req { cmd, n, reply }).map_err(|_| Error::Connection("connection closed".into()))?;
        // the driver enforces COMMAND_TIMEOUT per batch; this bounds the wait
        // for commands queued behind a stuck connect or a full send buffer
        let r = match compio::time::timeout(CONNECT_TIMEOUT + COMMAND_TIMEOUT, rx.recv_async()).await {
            Ok(r) => r.map_err(|_| Error::Connection("driver gone".into()))?,
            Err(_) => Err(Error::Connection("timed out".into())),
        };
        if matches!(r, Err(Error::Connection(_))) {
            crate::CONNECTION_ERRORS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        r
    }

    pub async fn cmd(&self, args: &[&[u8]]) -> Result<Value, Error> {
        let mut cmd = Vec::with_capacity(64);
        encode(args, &mut cmd);
        Ok(self.raw(cmd, 1).await?.pop().unwrap_or(Value::Nil))
    }
}

/// Read exactly one (non-push) reply.
async fn read_one(stream: &TcpStream, buf: &mut Vec<u8>) -> Result<Value, Error> {
    let mut stream = stream;
    loop {
        match decode(buf) {
            Ok(Some((frame, used))) => {
                buf.drain(..used);
                if is_push(&frame) {
                    continue;
                }
                return Ok(frame.into());
            }
            Ok(None) => {}
            Err(e) => return Err(Error::Connection(format!("protocol: {e:?}"))),
        }
        buf.reserve(4096);
        let BufResult(r, b) = stream.append(std::mem::take(buf)).await;
        *buf = b;
        match r {
            Ok(n) if n > 0 => {}
            Ok(_) => return Err(Error::Connection("closed".into())),
            Err(e) => return Err(Error::Connection(e.to_string())),
        }
    }
}

async fn request(stream: &TcpStream, buf: &mut Vec<u8>, args: &[&[u8]]) -> Result<Value, Error> {
    let mut out = Vec::new();
    encode(args, &mut out);
    let mut s = stream;
    let BufResult(r, _) = s.write_all(out).await;
    r.map_err(|e| Error::Connection(e.to_string()))?;
    read_one(stream, buf).await
}

/// Connect and negotiate the protocol.
pub(crate) async fn connect(address: &str, opts: &Options) -> Result<(TcpStream, Protocol, Vec<u8>), Error> {
    match compio::time::timeout(CONNECT_TIMEOUT, connect_inner(address, opts)).await {
        Ok(r) => r,
        Err(_) => Err(Error::Connection(format!("{address}: connect timed out"))),
    }
}

async fn connect_inner(address: &str, opts: &Options) -> Result<(TcpStream, Protocol, Vec<u8>), Error> {
    let stream = TcpStream::connect(address).await.map_err(|e| Error::Connection(format!("{address}: {e}")))?;
    let _ = stream.set_nodelay(true);
    set_keepalive(&stream);
    let mut buf = Vec::with_capacity(4096);
    let user = if opts.username.is_empty() { "default" } else { opts.username.as_str() };
    let hello = if opts.password.is_empty() {
        request(&stream, &mut buf, &[b"HELLO", b"3"]).await?
    } else {
        request(&stream, &mut buf, &[b"HELLO", b"3", b"AUTH", user.as_bytes(), opts.password.as_bytes()]).await?
    };
    let proto = match hello {
        Value::Error(e) if e.contains("NOAUTH") || e.contains("WRONGPASS") => return Err(Error::Server(e)),
        // RESP2-only server: authenticate the old way
        Value::Error(_) => {
            if !opts.password.is_empty() {
                let r = if opts.username.is_empty() {
                    request(&stream, &mut buf, &[b"AUTH", opts.password.as_bytes()]).await?
                } else {
                    request(&stream, &mut buf, &[b"AUTH", opts.username.as_bytes(), opts.password.as_bytes()]).await?
                };
                if let Value::Error(e) = r {
                    return Err(Error::Server(e));
                }
            }
            Protocol::Resp2
        }
        _ => Protocol::Resp3,
    };
    if opts.db != 0
        && let Value::Error(e) = request(&stream, &mut buf, &[b"SELECT", opts.db.to_string().as_bytes()]).await? {
            return Err(Error::Server(e));
        }
    Ok((stream, proto, buf))
}

async fn driver(address: String, opts: Options, rx: AsyncRx<List<Req>>) {
    let mut backoff = BACKOFF_MIN;
    loop {
        // every handle dropped while we were (re)connecting: stop, instead of
        // retrying a dead server forever in a task nobody can reach
        if rx.is_disconnected() && rx.is_empty() {
            return;
        }
        match connect(&address, &opts).await {
            Ok((stream, proto, buf)) => {
                tracing::debug!(%address, ?proto, "redis connected");
                backoff = BACKOFF_MIN;
                match serve(&stream, buf, &rx).await {
                    Ok(()) => return, // every handle dropped
                    Err(e) => tracing::warn!(%address, "redis connection lost: {e}"),
                }
            }
            Err(e) => {
                tracing::warn!(%address, "redis connect: {e}");
                // fail queued commands instead of letting callers hang
                while let Ok(r) = rx.try_recv() {
                    r.reply.send(Err(e.clone()));
                }
                compio::time::sleep(jitter(backoff)).await;
                backoff = (backoff * 2).min(BACKOFF_MAX);
            }
        }
    }
}

/// Pipeline queued commands until the connection fails or all handles drop.
async fn serve(stream: &TcpStream, mut inbuf: Vec<u8>, rx: &AsyncRx<List<Req>>) -> Result<(), Error> {
    let mut s = stream;
    let mut out = Vec::with_capacity(4096);
    type Waiter = (usize, TxOneshot<Result<Vec<Value>, Error>>);
    let mut waiting: VecDeque<Waiter> = VecDeque::new();
    let fail = |waiting: &mut VecDeque<Waiter>, e: &Error| {
        for (_, w) in waiting.drain(..) {
            w.send(Err(e.clone()));
        }
    };
    loop {
        let Ok(first) = rx.recv().await else { return Ok(()) };
        out.clear();
        out.extend_from_slice(&first.cmd);
        waiting.push_back((first.n, first.reply));
        while let Ok(r) = rx.try_recv() {
            out.extend_from_slice(&r.cmd);
            waiting.push_back((r.n, r.reply));
        }
        let deadline = std::time::Instant::now() + COMMAND_TIMEOUT;
        let res = match compio::time::timeout_at(deadline, s.write_all(std::mem::take(&mut out))).await {
            Ok(BufResult(res, o)) => {
                out = o;
                res.map_err(|e| Error::Connection(e.to_string()))
            }
            Err(_) => Err(Error::Connection("write timed out".into())),
        };
        if let Err(e) = res {
            fail(&mut waiting, &e);
            return Err(e);
        }
        while let Some((n, w)) = waiting.pop_front() {
            let mut replies = Vec::with_capacity(n);
            for _ in 0..n {
                let r = match compio::time::timeout_at(deadline, read_one(stream, &mut inbuf)).await {
                    Ok(r) => r,
                    Err(_) => Err(Error::Connection("reply timed out".into())),
                };
                match r {
                    Ok(v) => replies.push(v),
                    Err(e) => {
                        w.send(Err(e.clone()));
                        fail(&mut waiting, &e);
                        return Err(e);
                    }
                }
            }
            w.send(Ok(replies));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};

    use super::*;

    /// A RESP2-only server (rejects HELLO like Redis < 6): the client must
    /// fall back to AUTH + SELECT and keep working.
    #[compio::test]
    async fn falls_back_to_resp2() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut buf = [0u8; 4096];
            let mut seen = Vec::new();
            let replies: [&[u8]; 4] = [b"-ERR unknown command 'HELLO'\r\n", b"+OK\r\n", b"+OK\r\n", b"$5\r\nhello\r\n"];
            let mut i = 0;
            while i < replies.len() {
                let n = s.read(&mut buf).unwrap();
                if n == 0 {
                    return;
                }
                seen.extend_from_slice(&buf[..n]);
                // one reply per complete command received
                while i < replies.len() && seen.windows(1).filter(|w| w[0] == b'*').count() > i {
                    s.write_all(replies[i]).unwrap();
                    i += 1;
                }
            }
            let seen = String::from_utf8_lossy(&seen).into_owned();
            assert!(seen.contains("HELLO") && seen.contains("AUTH") && seen.contains("SELECT"), "{seen}");
        });
        let opts = Options { password: "pw".into(), db: 2, ..Default::default() };
        let (stream, proto, buf) = connect(&addr, &opts).await.unwrap();
        assert_eq!(proto, Protocol::Resp2);
        drop((stream, buf));
        let conn = Conn::spawn(addr, opts);
        let _ = conn;
    }
}
