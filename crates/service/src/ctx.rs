//! Per-shard service state and cross-shard messages.

use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;

use crabkit_auth::{Verified, VerificationKey};
use crabkit_http::Request;
use crabkit_rt::{Mesh, ShardId};
use crabkit_rtc::{Engine, ServiceEvent, Shard};
use crabkit_webhook::Notifier;

/// Immutable, process-wide service configuration.
pub struct ServiceConfig {
    pub config: crabkit_config::Config,
    pub keys: HashMap<String, VerificationKey>,
    pub secrets: HashMap<String, String>,
    pub node_id: String,
    pub version: String,
    /// shutdown requested: advertise SHUTTING_DOWN so no new rooms land here
    pub draining: std::sync::atomic::AtomicBool,
    /// shutting down: stop re-registering the node
    pub stopping: std::sync::atomic::AtomicBool,
    /// tracks in + out on this node (sampled; LiveKit `limit.num_tracks`)
    pub load_tracks: std::sync::atomic::AtomicU64,
    /// media bytes/s in + out on this node (sampled; `limit.bytes_per_sec`)
    pub load_bytes_per_sec: std::sync::atomic::AtomicU64,
    /// Redis layout for cluster state
    pub keyspace: crate::keyspace::Keyspace,
    /// unix time of the last successful cluster heartbeat (0 = none yet)
    pub last_heartbeat: std::sync::atomic::AtomicI64,
    /// TCP connections each shard accepts (see [`crate::limits`])
    pub conn_limit: usize,
    /// connected agent workers on this node (skip dispatch when zero)
    pub agent_workers: std::sync::atomic::AtomicUsize,
    /// embedded TURN (None = disabled)
    pub turn: Option<Arc<crate::turn::TurnShared>>,
    /// ICE servers every participant gets besides its TURN entry
    pub ice_base: Vec<crabkit_proto::IceServer>,
}

impl ServiceConfig {
    /// ICE servers for one participant: its TURN credentials first.
    /// Empty when TURN is off (the engine then uses the node defaults).
    pub fn ice_servers_for(&self, api_key: &str, identity: &str) -> Vec<crabkit_proto::IceServer> {
        let Some(turn) = &self.turn else { return Vec::new() };
        turn.ice_server(api_key, identity, false).into_iter().chain(self.ice_base.iter().cloned()).collect()
    }
}

/// A `/rtc` request whose room lives on another shard: the socket moves there.
pub struct Handoff {
    pub conn: crabkit_http::Conn,
    pub req: Request,
    pub verified: Verified,
    pub remote: std::net::SocketAddr,
}

/// A closure executed on a target shard with its state.
pub type Exec = Box<dyn FnOnce(&Rc<ShardState>) + Send>;

pub enum ShardMsg {
    Signal(Box<Handoff>),
    /// a `/rtc` socket for a room on a livekit-server node, for core 0
    SignalRelay(Box<Handoff>, String),
    /// a forward link from another node, for the destination room's shard
    Link(Box<Handoff>, String),
    /// an agent worker socket, for shard 0
    Agent(Box<Handoff>),
    Exec(Exec),
    /// subscriber-session / fan-out traffic between engines
    Relay(Vec<crabkit_rtc::Relay>),
}

pub struct ShardState {
    pub id: ShardId,
    pub mesh: Mesh<ShardMsg>,
    pub svc: Arc<ServiceConfig>,
    pub shard: Shard,
    pub webhooks: Notifier,
    /// cluster store (None = single node)
    pub redis: Option<crabkit_redis::Client>,
    /// agent workers (used on shard 0)
    pub agents: std::cell::RefCell<crate::agents::Registry>,
    /// egress/ingress/SIP state (Redis configured)
    pub io: Option<Rc<crabkit_io::Io>>,
    /// psrpc bus (core 0 only, Redis configured)
    pub bus: std::cell::RefCell<Option<crabkit_psrpc::Bus>>,
    /// livekit-server node services (topics, participant store)
    pub nodes: crate::nodes::NodeState,
    /// forward links to/from other crabkit nodes
    pub links: Rc<crate::links::Registry>,
    pub limiter: Rc<crate::limits::ConnLimiter>,
}

impl ShardState {
    pub fn shard_for(&self, room: &str) -> ShardId {
        crabkit_rt::shard_for(room, self.mesh.len())
    }

    /// Run `f` on the engine of `shard` and return its result.
    pub async fn exec<R, F>(self: &Rc<Self>, shard: ShardId, f: F) -> Option<R>
    where
        R: Send + 'static,
        F: FnOnce(&mut Engine, Instant) -> R + Send + 'static,
    {
        if shard == self.id {
            let r = f(&mut self.shard.engine.borrow_mut(), Instant::now());
            self.pump_events();
            return Some(r);
        }
        let (tx, rx) = crossfire::oneshot::oneshot::<R>();
        let msg = ShardMsg::Exec(Box::new(move |st: &Rc<ShardState>| {
            let r = f(&mut st.shard.engine.borrow_mut(), Instant::now());
            st.pump_events();
            tx.send(r);
        }));
        self.mesh.send(shard, msg).ok()?;
        rx.recv_async().await.ok()
    }

    /// Run `f` on every shard and collect the results.
    pub async fn exec_all<R, F>(self: &Rc<Self>, f: F) -> Vec<R>
    where
        R: Send + 'static,
        F: Fn(&mut Engine, Instant) -> R + Send + Sync + Clone + 'static,
    {
        let mut out = Vec::with_capacity(self.mesh.len());
        for shard in self.mesh.shards() {
            if let Some(r) = self.exec(shard, f.clone()).await {
                out.push(r);
            }
        }
        out
    }

    /// Forward engine side effects (webhooks, token refreshes).
    /// Run `f` on `shard` without waiting (inline when it is this one).
    pub fn post<F>(self: &Rc<Self>, shard: ShardId, f: F)
    where
        F: FnOnce(&Rc<ShardState>) + Send + 'static,
    {
        if shard == self.id {
            f(self);
        } else if self.mesh.send(shard, ShardMsg::Exec(Box::new(f))).is_err() {
            tracing::warn!(%shard, "shard unavailable");
        }
    }

    pub fn pump_events(self: &Rc<Self>) {
        let events = std::mem::take(&mut self.shard.engine.borrow_mut().events);
        for ev in events {
            match ev {
                ServiceEvent::Webhook(w) => self.webhooks.notify(w),
                ServiceEvent::ClaimsChanged { room, identity } => {
                    crate::rtc::refresh_token(self, &room, &identity, None);
                }
                ev @ (ServiceEvent::RoomUpsert(_) | ServiceEvent::RoomClosed(_) | ServiceEvent::RoomEvicted(_)) => {
                    if self.redis.is_some() {
                        let copy = match &ev {
                            ServiceEvent::RoomUpsert(r) => ServiceEvent::RoomUpsert(r.clone()),
                            ServiceEvent::RoomClosed(n) => ServiceEvent::RoomClosed(n.clone()),
                            ServiceEvent::RoomEvicted(n) => ServiceEvent::RoomEvicted(n.clone()),
                            _ => unreachable!(),
                        };
                        self.participant_event(copy);
                    }
                    self.cluster_event(ev)
                }
                ev @ (ServiceEvent::ParticipantUpsert(..) | ServiceEvent::ParticipantGone { .. }) => self.participant_event(ev),
                ServiceEvent::LinkClose(link) => self.links.close(link),
                ServiceEvent::LaunchAgents(reqs) => {
                    let origin = self.id;
                    if self.redis.is_some() {
                        // cluster: any node's workers (psrpc AgentInternal)
                        self.post(ShardId(0), move |st| {
                            tokio::task::spawn_local(crate::agents::cluster::launch(st.clone(), reqs, origin));
                        });
                        continue;
                    }
                    if self.svc.agent_workers.load(std::sync::atomic::Ordering::Acquire) == 0 {
                        continue;
                    }
                    self.post(ShardId(0), move |st| {
                        tokio::task::spawn_local(crate::agents::launch(st.clone(), reqs, origin));
                    });
                }
                ServiceEvent::StartEgress(req) => crate::psrpc::launch_auto_egress(self, *req),
                ServiceEvent::TerminateJobs(jobs) => {
                    if self.redis.is_some() {
                        self.post(ShardId(0), move |st| {
                            tokio::task::spawn_local(crate::agents::cluster::terminate(st.clone(), jobs));
                        });
                    } else {
                        self.post(ShardId(0), move |st| crate::agents::terminate(st, jobs));
                    }
                }
            }
        }
    }
}
