//! Forward links between crabkit nodes: the transport under
//! `crabkit_rtc::link` (ForwardParticipant into a room on another node).
//!
//! The source room's core opens a TCP connection to the destination node's
//! HTTP port and upgrades it (`GET /crabkit/link?room=…`, `Upgrade:
//! crabkit-link`, a Bearer token from the cluster's API keys with `roomAdmin`
//! for the destination room). The destination node moves the socket to the
//! core of that room. From then on both ends exchange length-prefixed
//! (`u32` big-endian) protobuf frames; closing the connection ends the
//! forward on both sides.

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use crabkit_auth::AccessToken;
use crabkit_http::{Conn, Request, Response};
use crabkit_proto::Message;
use crabkit_psrpc::{Code, Error};
use crabkit_rtc::link::{Frame, LinkId};
use rustc_hash::FxHashMap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::ctx::{Handoff, ShardMsg, ShardState};

pub const PATH: &str = "/crabkit/link";
const UPGRADE: &str = "crabkit-link";
const MAX_FRAME: usize = 4 << 20;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// This shard's open links (frame writers).
#[derive(Default)]
pub struct Registry {
    writers: RefCell<FxHashMap<LinkId, crossfire::MTx<crossfire::mpsc::List<Vec<u8>>>>>,
}

impl Registry {
    pub fn send(&self, link: LinkId, frame: Frame) {
        let body = frame.encode_to_vec();
        let mut out = Vec::with_capacity(4 + body.len());
        out.extend_from_slice(&(body.len() as u32).to_be_bytes());
        out.extend_from_slice(&body);
        if let Some(tx) = self.writers.borrow().get(&link) {
            let _ = tx.send(out);
        }
    }

    /// Stop writing: the connection closes once queued frames are out.
    pub fn close(&self, link: LinkId) {
        self.writers.borrow_mut().remove(&link);
    }
}

/// Drive a link's connection on this shard.
fn run(st: &Rc<ShardState>, link: LinkId, stream: TcpStream, buffered: Vec<u8>, admission: Option<Conn>) {
    let _ = stream.set_nodelay(true);
    let (tx, rx) = crossfire::mpsc::unbounded_async::<Vec<u8>>();
    st.links.writers.borrow_mut().insert(link, tx);
    let (mut r, mut w) = stream.into_split();
    tokio::task::spawn_local(async move {
        let mut batch = Vec::with_capacity(64 * 1024);
        while let Ok(first) = rx.recv().await {
            batch.clear();
            batch.extend_from_slice(&first);
            while batch.len() < 256 * 1024 {
                match rx.try_recv() {
                    Ok(more) => batch.extend_from_slice(&more),
                    Err(_) => break,
                }
            }
            let res = w.write_all(&batch).await;
            if res.is_err() {
                break;
            }
        }
        let _ = w.shutdown().await;
    });
    let st = st.clone();
    tokio::task::spawn_local(async move {
        let _admission = admission;
        let mut buf = buffered;
        'read: loop {
            // every complete frame in the buffer
            let mut at = 0;
            while buf.len() - at >= 4 {
                let n = u32::from_be_bytes(buf[at..at + 4].try_into().expect("4 bytes")) as usize;
                if n > MAX_FRAME {
                    tracing::warn!(?link, n, "forward link frame too large");
                    break 'read;
                }
                if buf.len() - at - 4 < n {
                    break;
                }
                match Frame::decode(&buf[at + 4..at + 4 + n]) {
                    Ok(frame) => {
                        st.shard.engine.borrow_mut().on_link_frame(link, frame, Instant::now());
                        st.pump_events();
                    }
                    Err(e) => {
                        tracing::warn!(?link, "bad forward link frame: {e}");
                        break 'read;
                    }
                }
                at += 4 + n;
            }
            buf.drain(..at);
            buf.reserve(64 * 1024);
            let res = r.read_buf(&mut buf).await;
            match res {
                Ok(n) if n > 0 => {}
                _ => break,
            }
        }
        st.links.close(link);
        st.shard.engine.borrow_mut().on_link_closed(link, Instant::now());
        st.pump_events();
    });
}

// ------------------------------------------------------------------ source side

fn token(st: &ShardState, dest: &str) -> Option<String> {
    let (key, secret) = st.svc.secrets.iter().next()?;
    let grants = crabkit_auth::ClaimGrants {
        identity: format!("crabkit-link:{}", st.svc.node_id),
        video: Some(crabkit_auth::VideoGrant { room: dest.to_owned(), room_admin: true, ..Default::default() }),
        ..Default::default()
    };
    Some(AccessToken::new(key.clone(), secret.clone()).grants(grants).ttl(Duration::from_secs(60)).to_jwt())
}

fn pct(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Open a link to `addr` and forward `identity` of `room` (on this shard)
/// into `dest` there.
pub async fn open(st: Rc<ShardState>, addr: String, room: String, identity: String, dest: String) -> Result<(), Error> {
    let (r, i, d) = (room.clone(), identity.clone(), dest.clone());
    if st.shard.engine.borrow().forward_link_of(&r, &i, &d).is_some() {
        return Ok(()); // already forwarded there
    }
    let unavailable = |m: String| Error::new(Code::Unavailable, m);
    let mut stream = match tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&addr)).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => return Err(unavailable(format!("destination node unreachable: {e}"))),
        Err(_) => return Err(unavailable("destination node unreachable: connect timed out".into())),
    };
    let tok = token(&st, &dest).ok_or_else(|| Error::new(Code::Internal, "no API key to sign with"))?;
    let head = format!(
        "GET {PATH}?room={} HTTP/1.1\r\nhost: {addr}\r\nauthorization: Bearer {tok}\r\nconnection: Upgrade\r\nupgrade: {UPGRADE}\r\n\r\n",
        pct(&dest)
    );
    if stream.write_all(head.as_bytes()).await.is_err() {
        return Err(unavailable("destination node closed the link".into()));
    }
    // the response head; whatever follows it is already link traffic
    let mut buf = Vec::with_capacity(4096);
    let end = loop {
        let res = stream.read_buf(&mut buf).await;
        match res {
            Ok(n) if n > 0 => {}
            _ => return Err(unavailable("destination node closed the link".into())),
        }
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        if buf.len() > 16 * 1024 {
            return Err(unavailable("bad link response".into()));
        }
    };
    let status = std::str::from_utf8(&buf[..end]).unwrap_or("").split_whitespace().nth(1).unwrap_or("").to_owned();
    if status != "101" {
        let body = String::from_utf8_lossy(&buf[end..]).into_owned();
        return Err(Error::new(
            Code::FailedPrecondition,
            format!("destination node refused the link ({status}): {body}"),
        ));
    }
    let leftover = buf.split_off(end);
    let link = st.shard.engine.borrow_mut().new_link_id();
    run(&st, link, stream, leftover, None);
    let res = st.shard.engine.borrow_mut().forward_participant_link(&room, &identity, &dest, link, Instant::now());
    st.pump_events();
    if let Err(e) = res {
        st.links.close(link);
        return Err(crate::moves::api_err(e));
    }
    tracing::info!(%room, %identity, %dest, %addr, ?link, "forwarding participant to another node");
    Ok(())
}

// ------------------------------------------------------------------ destination side

/// `GET /crabkit/link` (any shard): authenticate, then serve on the room's shard.
pub async fn handle(st: Rc<ShardState>, conn: Conn, req: Request, remote: SocketAddr) {
    let fail = |status: u16, msg: &str| Response::text(status, msg.to_owned());
    if !req.header("upgrade").is_some_and(|u| u.eq_ignore_ascii_case(UPGRADE)) {
        conn.respond(fail(400, "expected a crabkit-link upgrade"));
        return;
    }
    let v = match crate::auth::authenticate(&st.svc, &req) {
        Ok(Some(v)) => v,
        Ok(None) => {
            conn.respond(fail(401, "permissions denied"));
            return;
        }
        Err(r) => {
            conn.respond(r);
            return;
        }
    };
    let room = req.query_param("room").map(|r| r.into_owned()).unwrap_or_default();
    let g = v.grants.video();
    if room.is_empty() || !(g.room_admin && g.room == room) {
        conn.respond(fail(401, "permissions denied"));
        return;
    }
    let target = st.shard_for(&room);
    if target == st.id {
        accept(st, conn, room).await;
        return;
    }
    let h = Handoff { conn, req, verified: v, remote };
    if st.mesh.send(target, ShardMsg::Link(Box::new(h), room)).is_err() {
        tracing::warn!(%target, "shard unavailable for a forward link");
    }
}

/// A link handed to this (the destination room's) shard.
pub async fn serve_handoff(st: Rc<ShardState>, h: Handoff, room: String) {
    accept(st, h.conn, room).await;
}

async fn accept(st: Rc<ShardState>, mut conn: Conn, room: String) {
    let reply = Response::new(101).header("connection", "Upgrade").header("upgrade", UPGRADE);
    let Ok((stream, leftover)) = conn.upgrade(reply).await else { return };
    let link = st.shard.engine.borrow_mut().new_link_id();
    st.shard.engine.borrow_mut().link_dest_open(link, &room);
    tracing::info!(%room, ?link, "forward link from another node");
    run(&st, link, stream, leftover, Some(conn));
}

/// Forward into `dest`, a room on crabkit node `node` (from any shard).
pub async fn forward_to_node(
    st: &Rc<ShardState>,
    node: &str,
    room: String,
    identity: String,
    dest: String,
) -> Result<(), Error> {
    let addr = st.node_addr(node).await.ok_or_else(|| {
        Error::new(Code::FailedPrecondition, "destination room is on a node that is not a crabkit node")
    })?;
    let (tx, rx) = crossfire::oneshot::oneshot::<Result<(), Error>>();
    st.post(st.shard_for(&room), move |sst| {
        let sst = sst.clone();
        tokio::task::spawn_local(async move { tx.send(open(sst, addr, room, identity, dest).await) });
    });
    rx.recv_async().await.map_err(|_| Error::new(Code::Unavailable, "shard unavailable"))?
}
