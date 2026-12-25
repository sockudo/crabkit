//! Shard-local SFU core.
//!
//! Note: many protocol fields LiveKit marks deprecated are still on the wire
//! and read by older clients, so they are populated deliberately.
//!
//! One [`Engine`] per shard owns every room, participant and WebRTC session
//! hashed to that shard. [`Shard::spawn`] drives it: Tokio UDP receive,
//! str0m timers, and periodic housekeeping, all on the shard's single thread.

#![allow(deprecated)]

mod api;
mod data;
mod dynacast;
pub mod egress;
pub mod fanout;
mod features;
mod forward;
pub mod link;
pub mod datatrack;
pub mod agents;
mod engine;
mod deadline;
pub mod ids;
mod media;
pub mod pc;
pub mod queue;
mod room;
mod session;
mod signal;
pub mod signal_item;
mod state;
pub mod udp;
pub mod whip;
#[cfg(test)]
mod tests;

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

pub use api::ApiError;
pub use engine::{Engine, EngineConfig, EngineStats, MediaSocket, RelaySender, ServiceEvent};
pub use fanout::{Lane, Relay};
pub use forward::MoveSnapshot;
pub use features::{RpcError, RpcResult};
pub use agents::{LaunchRequest, TerminateReason};
pub use session::{JoinError, JoinParams, Joined, PROTOCOL_VERSION, is_dependent, leave_request};
pub use signal_item::{SharedSignal, SignalItem};
pub use state::{Pid, SignalQueue};

use futures_util::FutureExt;

/// A shard's engine plus the tasks that drive it.
pub struct Shard {
    pub engine: Rc<RefCell<Engine>>,
}

const HOUSEKEEPING: Duration = Duration::from_millis(100);
const RECV_BUF: usize = 2048;

impl Shard {
    /// Bind one media socket per `(bind, advertised)` pair and build the engine.
    pub fn new(cfg: Rc<EngineConfig>, addrs: &[(SocketAddr, SocketAddr)]) -> std::io::Result<(Self, Vec<std::net::UdpSocket>)> {
        let mut sockets = Vec::with_capacity(addrs.len());
        let mut recv = Vec::with_capacity(addrs.len());
        for (bind, advertised) in addrs {
            let sock = udp::bind_media_socket(*bind, false)?;
            recv.push(sock.try_clone()?);
            sockets.push(MediaSocket { advertised: *advertised, tx: udp::TxBatch::new(sock) });
        }
        let engine = Engine::new(cfg, sockets)?;
        Ok((Self { engine: Rc::new(RefCell::new(engine)) }, recv))
    }

    /// Spawn the receive, timer and housekeeping loops on the current runtime.
    pub fn spawn(&self, recv_sockets: Vec<std::net::UdpSocket>) -> std::io::Result<()> {
        for (idx, recv_socket) in recv_sockets.into_iter().enumerate() {
            let socket = tokio::net::UdpSocket::from_std(recv_socket)?;
            let engine = self.engine.clone();
            tokio::task::spawn_local(async move {
                let mut buf = [0; RECV_BUF];
                loop {
                    match socket.recv_from(&mut buf).await {
                        Ok((n, src)) => engine.borrow_mut().on_datagram(Instant::now(), idx, src, &buf[..n]),
                        Err(e) => tracing::debug!("udp recv: {e}"),
                    }
                }
            });
        }

        let timer = deadline::Deadline::new()?;
        let engine = self.engine.clone();
        tokio::task::spawn_local(async move {
            let notify = engine.borrow().timer_notify.clone();
            loop {
                let deadline = {
                    let mut e = engine.borrow_mut();
                    let d = e.next_deadline();
                    e.armed_deadline = Some(d.unwrap_or_else(|| Instant::now() + HOUSEKEEPING));
                    d
                };
                let sleep = match deadline {
                    Some(d) => timer.wait(d).left_future(),
                    None => tokio::time::sleep(HOUSEKEEPING).right_future(),
                };
                futures_util::select_biased! {
                    _ = notify.notified().fuse() => {}
                    _ = sleep.fuse() => {}
                }
                engine.borrow_mut().on_timeout(Instant::now());
            }
        });

        let engine = self.engine.clone();
        tokio::task::spawn_local(async move {
            loop {
                tokio::time::sleep(HOUSEKEEPING).await;
                engine.borrow_mut().tick(Instant::now());
            }
        });
        Ok(())
    }
}
