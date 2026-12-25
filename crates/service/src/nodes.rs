//! livekit-server nodes in the same cluster: the node-to-node psrpc services.
//!
//! crabkit nodes talk to each other over HTTP (a WebSocket splice and
//! forwarded Twirp calls), but a livekit-server node only speaks psrpc. So a
//! crabkit node also serves what livekit-server expects of an RTC node:
//!
//! - `Signal.RelaySignal` (stream, topic = node id): signalling for
//!   participants whose WebSocket landed on a livekit node ([`crate::relay`]);
//! - `RoomManager.CreateRoom` (topic = node id);
//! - `Room.*` and `AgentDispatchInternal.*` (topic = room name) for its rooms;
//! - `Participant.*` (topic = `<room>_<identity>`) for its participants;
//!
//! and keeps `room_participants:<room>` up to date, which livekit-server's
//! RoomService reads for ListParticipants / GetParticipant. For rooms that
//! live on a livekit node it calls the same services ([`call`]).

use std::cell::{OnceCell, RefCell};
use std::future::Future;
use std::rc::Rc;

use crabkit_proto::{self as pb, Message, rpc};
use crabkit_psrpc::{Bus, Code, Error, Handler, Method};
use crabkit_rt::ShardId;
use crabkit_rtc::ApiError;
use rustc_hash::FxHashSet;

use crate::ctx::ShardState;


/// Per-shard node-service state.
#[derive(Default)]
pub struct NodeState {
    /// ordered `room_participants` writes of this shard
    store: OnceCell<crossfire::MTx<crossfire::mpsc::List<StoreOp>>>,
    /// rooms / participants of this shard whose topics were requested
    announced: RefCell<FxHashSet<String>>,
    /// shard 0: topics that should be served
    topics: RefCell<FxHashSet<String>>,
    /// crabkit node addresses that refused a direct connection, until when
    pub(crate) unreachable: RefCell<rustc_hash::FxHashMap<String, std::time::Instant>>,
    /// placement: the decoded `nodes` hash and when it was read
    #[allow(clippy::type_complexity)]
    pub(crate) cache: RefCell<Option<(std::time::Instant, (i64, Vec<(String, pb::Node)>))>>,
}

enum StoreOp {
    Upsert(String, Box<pb::ParticipantInfo>),
    Gone(String, String),
    RoomGone(String),
}

/// `google.protobuf.Empty`
#[derive(Clone, PartialEq, prost::Message)]
pub struct Empty {}

pub fn participant_topic(room: &str, identity: &str) -> String {
    format!("{room}_{identity}")
}

fn api_err(e: ApiError) -> Error {
    match e {
        ApiError::NotFound(m) => Error::new(Code::NotFound, m),
        ApiError::InvalidArgument(m) => Error::new(Code::InvalidArgument, m),
        ApiError::FailedPrecondition(m) => Error::new(Code::FailedPrecondition, m),
    }
}

fn shard_gone() -> Error {
    Error::new(Code::Unavailable, "shard unavailable")
}

fn method(service: &'static str, method: &'static str, topic: &str) -> Method {
    Method { service, method, topic: vec![topic.to_owned()], queue: true, require_claim: true }
}

/// A psrpc handler over typed protobuf messages.
fn typed<Req, Resp, F, Fut>(f: F) -> Handler
where
    Req: Message + Default + 'static,
    Resp: Message + 'static,
    F: Fn(Req) -> Fut + 'static,
    Fut: Future<Output = Result<Resp, Error>> + 'static,
{
    let f = Rc::new(f);
    Rc::new(move |inc| {
        let f = f.clone();
        Box::pin(async move {
            let req = Req::decode(inc.request.as_ref()).map_err(|e| Error::new(Code::MalformedRequest, e.to_string()))?;
            f(req).await.map(|r| r.encode_to_vec())
        })
    })
}

/// Run `f` on the engine of `room`'s shard.
async fn on_room<R, F>(st: &Rc<ShardState>, room: &str, f: F) -> Result<R, Error>
where
    R: Send + 'static,
    F: FnOnce(&mut crabkit_rtc::Engine, std::time::Instant) -> Result<R, ApiError> + Send + 'static,
{
    st.exec(st.shard_for(room), f).await.ok_or_else(shard_gone)?.map_err(api_err)
}

// ---------------------------------------------------------------- engine events

impl ShardState {
    fn store_op(self: &Rc<Self>, op: StoreOp) {
        let Some(redis) = self.redis.clone() else { return };
        let ks = self.svc.keyspace;
        let tx = self.nodes.store.get_or_init(|| {
            let (tx, rx) = crossfire::mpsc::unbounded_async::<StoreOp>();
            tokio::task::spawn_local(async move {
                while let Ok(op) = rx.recv().await {
                    let res = match op {
                        StoreOp::Upsert(room, info) => {
                            redis.hset(&ks.participants_key(&room), &info.identity, &info.encode_to_vec()).await
                        }
                        StoreOp::Gone(room, identity) => redis.hdel(&ks.participants_key(&room), &identity).await,
                        StoreOp::RoomGone(room) => {
                            let key = ks.participants_key(&room);
                            redis.cmd(&[b"DEL", key.as_bytes()]).await.map(|_| ())
                        }
                    };
                    if let Err(e) = res {
                        tracing::debug!("participant store: {e}");
                    }
                }
            });
            tx
        });
        let _ = tx.send(op);
    }

    /// Cluster bookkeeping for a participant change on this shard.
    pub(crate) fn participant_event(self: &Rc<Self>, ev: crabkit_rtc::ServiceEvent) {
        use crabkit_rtc::ServiceEvent as E;
        let native = self.svc.keyspace.native();
        match ev {
            E::ParticipantUpsert(room, info) => {
                let topic = participant_topic(&room, &info.identity);
                // native layout: node-addressed handlers, nothing per participant
                if !native && self.nodes.announced.borrow_mut().insert(format!("p:{topic}")) {
                    let (r, i) = (room.clone(), info.identity.clone());
                    self.post(ShardId(0), move |st| serve_participant(st, r, i));
                }
                self.store_op(StoreOp::Upsert(room, info));
            }
            E::ParticipantGone { room, identity, store } => {
                let topic = participant_topic(&room, &identity);
                if self.nodes.announced.borrow_mut().remove(&format!("p:{topic}")) {
                    self.post(ShardId(0), move |st| unserve(st, &format!("p:{topic}")));
                }
                if store {
                    self.store_op(StoreOp::Gone(room, identity));
                }
            }
            E::RoomUpsert(ref room) => {
                if !native && self.nodes.announced.borrow_mut().insert(format!("r:{}", room.name)) {
                    let name = room.name.clone();
                    self.post(ShardId(0), move |st| serve_room(st, name));
                }
            }
            E::RoomClosed(ref name) | E::RoomEvicted(ref name) => {
                if self.nodes.announced.borrow_mut().remove(&format!("r:{name}")) {
                    let key = format!("r:{name}");
                    self.post(ShardId(0), move |st| unserve(st, &key));
                }
                // an evicted room's participants are the new owner's now
                if matches!(ev, E::RoomClosed(_)) {
                    self.store_op(StoreOp::RoomGone(name.clone()));
                }
            }
            _ => {}
        }
    }
}

// ---------------------------------------------------------------- topic registry (shard 0)

const ROOM_METHODS: [&str; 5] = ["DeleteRoom", "SendData", "UpdateRoomMetadata", "ListParticipants", "GetParticipant"];
const DISPATCH_METHODS: [&str; 3] = ["CreateDispatch", "DeleteDispatch", "ListDispatch"];
const WHIP_METHODS: [&str; 3] = ["ICETrickle", "ICERestart", "DeleteSession"];
const PARTICIPANT_METHODS: [&str; 7] = [
    "RemoveParticipant",
    "MutePublishedTrack",
    "UpdateParticipant",
    "UpdateSubscriptions",
    "ForwardParticipant",
    "MoveParticipant",
    "PerformRpc",
];

fn methods_of(key: &str) -> Vec<Method> {
    if let Some(room) = key.strip_prefix("r:") {
        let mut v: Vec<Method> = ROOM_METHODS.iter().map(|m| method("Room", m, room)).collect();
        v.extend(DISPATCH_METHODS.iter().map(|m| method("AgentDispatchInternal", m, room)));
        v
    } else if let Some(topic) = key.strip_prefix("p:") {
        let mut v: Vec<Method> = PARTICIPANT_METHODS.iter().map(|m| method("Participant", m, topic)).collect();
        v.extend(WHIP_METHODS.iter().map(|m| method("WHIPParticipant", m, topic)));
        v
    } else {
        Vec::new()
    }
}

fn bus_of(st: &ShardState) -> Option<Bus> {
    st.bus.borrow().clone()
}

/// Register `handlers` for `key` unless it was withdrawn meanwhile.
fn register_all(st: &Rc<ShardState>, key: String, handlers: Vec<(Method, Handler)>) {
    let Some(bus) = bus_of(st) else { return };
    if !st.nodes.topics.borrow_mut().insert(key.clone()) {
        return;
    }
    let st = st.clone();
    tokio::task::spawn_local(async move {
        for (m, h) in handlers {
            if let Err(e) = bus.register(m.clone(), None, h).await {
                tracing::warn!(service = m.service, method = m.method, "psrpc register: {e}");
            }
        }
        // withdrawn while subscribing: undo
        if !st.nodes.topics.borrow().contains(&key) {
            for m in methods_of(&key) {
                bus.unregister(&m);
            }
        }
    });
}

fn unserve(st: &Rc<ShardState>, key: &str) {
    if !st.nodes.topics.borrow_mut().remove(key) {
        return;
    }
    if let Some(bus) = bus_of(st) {
        for m in methods_of(key) {
            bus.unregister(&m);
        }
    }
}

fn serve_room(st: &Rc<ShardState>, room: String) {
    let key = format!("r:{room}");
    let hs = room_handlers(st, &room);
    register_all(st, key, hs);
}

/// Room-level handlers on `topic`: the room name (livekit layout) or this
/// node's id (native layout). Every request names its room.
fn room_handlers(st: &Rc<ShardState>, topic: &str) -> Vec<(Method, Handler)> {
    let room = topic.to_owned();
    let mut hs: Vec<(Method, Handler)> = Vec::new();
    let r = room.clone();
    let s = st.clone();
    hs.push((
        method("Room", "DeleteRoom", &room),
        typed(move |req: pb::DeleteRoomRequest| {
            let (s, _r) = (s.clone(), r.clone());
            async move {
                let name = req.room.clone();
                on_room(&s, &name, move |e, now| e.delete_room(&req.room, now)).await?;
                Ok(pb::DeleteRoomResponse {})
            }
        }),
    ));
    let s = st.clone();
    hs.push((
        method("Room", "SendData", &room),
        typed(move |req: pb::SendDataRequest| {
            let s = s.clone();
            async move {
                let name = req.room.clone();
                on_room(&s, &name, move |e, now| e.send_data(&req, now)).await?;
                Ok(pb::SendDataResponse {})
            }
        }),
    ));
    let s = st.clone();
    hs.push((
        method("Room", "UpdateRoomMetadata", &room),
        typed(move |req: pb::UpdateRoomMetadataRequest| {
            let s = s.clone();
            async move {
                let name = req.room.clone();
                on_room(&s, &name, move |e, now| e.update_room_metadata(&req.room, &req.metadata, now)).await
            }
        }),
    ));
    let s = st.clone();
    hs.push((
        method("Room", "ListParticipants", &room),
        typed(move |req: pb::ListParticipantsRequest| {
            let s = s.clone();
            async move {
                let name = req.room.clone();
                let participants = on_room(&s, &name, move |e, _| e.list_participants(&req.room)).await?;
                Ok(pb::ListParticipantsResponse { participants })
            }
        }),
    ));
    let s = st.clone();
    hs.push((
        method("Room", "GetParticipant", &room),
        typed(move |req: pb::RoomParticipantIdentity| {
            let s = s.clone();
            async move {
                let name = req.room.clone();
                on_room(&s, &name, move |e, _| e.get_participant(&req.room, &req.identity)).await
            }
        }),
    ));
    let s = st.clone();
    let r = room.clone();
    hs.push((
        method("AgentDispatchInternal", "CreateDispatch", &room),
        typed(move |d: pb::AgentDispatch| {
            let (s, r) = (s.clone(), r.clone());
            async move {
                let req = pb::CreateAgentDispatchRequest {
                    agent_name: d.agent_name,
                    room: if d.room.is_empty() { r.clone() } else { d.room },
                    metadata: d.metadata,
                    restart_policy: d.restart_policy,
                    deployment: d.deployment,
                    attributes: d.attributes,
                    thread_id: d.thread_id,
                };
                let id = if d.id.is_empty() { crabkit_psrpc::new_id("AD_") } else { d.id };
                let name = req.room.clone();
                on_room(&s, &name, move |e, now| e.create_dispatch_with_id(&req, id, now)).await
            }
        }),
    ));
    let s = st.clone();
    let r = room.clone();
    hs.push((
        method("AgentDispatchInternal", "DeleteDispatch", &room),
        typed(move |req: pb::DeleteAgentDispatchRequest| {
            let (s, r) = (s.clone(), r.clone());
            async move {
                let name = if req.room.is_empty() { r } else { req.room.clone() };
                on_room(&s, &name, move |e, now| e.delete_dispatch(&req.room, &req.dispatch_id, now)).await
            }
        }),
    ));
    let s = st.clone();
    let r = room;
    hs.push((
        method("AgentDispatchInternal", "ListDispatch", &r.clone()),
        typed(move |req: pb::ListAgentDispatchRequest| {
            let (s, r) = (s.clone(), r.clone());
            async move {
                let name = if req.room.is_empty() { r } else { req.room.clone() };
                let agent_dispatches = on_room(&s, &name, move |e, _| e.list_dispatch(&req.room, &req.dispatch_id)).await?;
                Ok(pb::ListAgentDispatchResponse { agent_dispatches })
            }
        }),
    ));
    hs
}

fn serve_participant(st: &Rc<ShardState>, room: String, identity: String) {
    let topic = participant_topic(&room, &identity);
    let key = format!("p:{topic}");
    let hs = participant_handlers(st, &topic);
    register_all(st, key, hs);
}

/// Participant-level handlers on `topic`: `<room>_<identity>` (livekit
/// layout) or this node's id (native layout). Every request names its room
/// and participant.
fn participant_handlers(st: &Rc<ShardState>, topic: &str) -> Vec<(Method, Handler)> {
    let topic = topic.to_owned();
    let mut hs: Vec<(Method, Handler)> = Vec::new();
    let s = st.clone();
    hs.push((
        method("Participant", "RemoveParticipant", &topic),
        typed(move |req: pb::RoomParticipantIdentity| {
            let s = s.clone();
            async move {
                let name = req.room.clone();
                on_room(&s, &name, move |e, now| e.remove_participant(&req.room, &req.identity, now)).await?;
                Ok(pb::RemoveParticipantResponse {})
            }
        }),
    ));
    let s = st.clone();
    hs.push((
        method("Participant", "MutePublishedTrack", &topic),
        typed(move |req: pb::MuteRoomTrackRequest| {
            let s = s.clone();
            async move {
                let name = req.room.clone();
                let track = on_room(&s, &name, move |e, now| {
                    e.mute_published_track(&req.room, &req.identity, &req.track_sid, req.muted, now)
                })
                .await?;
                Ok(pb::MuteRoomTrackResponse { track: Some(track) })
            }
        }),
    ));
    let s = st.clone();
    hs.push((
        method("Participant", "UpdateParticipant", &topic),
        typed(move |req: pb::UpdateParticipantRequest| {
            let s = s.clone();
            async move {
                let name = req.room.clone();
                on_room(&s, &name, move |e, now| e.update_participant(&req, now)).await
            }
        }),
    ));
    let s = st.clone();
    hs.push((
        method("Participant", "UpdateSubscriptions", &topic),
        typed(move |req: pb::UpdateSubscriptionsRequest| {
            let s = s.clone();
            async move {
                let name = req.room.clone();
                on_room(&s, &name, move |e, now| e.update_subscriptions(&req, now)).await?;
                Ok(pb::UpdateSubscriptionsResponse {})
            }
        }),
    ));
    let s = st.clone();
    hs.push((
        method("Participant", "ForwardParticipant", &topic),
        typed(move |req: pb::ForwardParticipantRequest| {
            let s = s.clone();
            async move { crate::moves::forward_participant(&s, req).await }
        }),
    ));
    let s = st.clone();
    hs.push((
        method("Participant", "MoveParticipant", &topic),
        typed(move |req: pb::MoveParticipantRequest| {
            let s = s.clone();
            async move { crate::moves::move_participant(&s, req).await }
        }),
    ));
    let s = st.clone();
    hs.push((
        method("Participant", "PerformRpc", &topic),
        typed(move |req: pb::PerformRpcRequest| {
            let s = s.clone();
            async move { perform_rpc(&s, req).await }
        }),
    ));
    let s = st.clone();
    hs.push((
        method("WHIPParticipant", "ICETrickle", &topic),
        typed(move |req: rpc::WhipParticipantIceTrickleRequest| {
            let s = s.clone();
            async move {
                let room = req.room.clone();
                s.exec(s.shard_for(&room), move |e, now| {
                    e.whip_trickle(&req.room, &req.participant_identity, &req.participant_id, &req.ice_session_id, &req.sdp_fragment, now)
                })
                .await
                .ok_or_else(shard_gone)?
                .map_err(crate::whip::whip_psrpc_err)?;
                Ok(Empty {})
            }
        }),
    ));
    let s = st.clone();
    hs.push((
        method("WHIPParticipant", "ICERestart", &topic),
        typed(move |req: rpc::WhipParticipantIceRestartRequest| {
            let s = s.clone();
            async move {
                let room = req.room.clone();
                let (sdp_fragment, ice_session_id) = s
                    .exec(s.shard_for(&room), move |e, now| {
                        e.whip_ice_restart(&req.room, &req.participant_identity, &req.participant_id, &req.sdp_fragment, now)
                    })
                    .await
                    .ok_or_else(shard_gone)?
                    .map_err(crate::whip::whip_psrpc_err)?;
                Ok(rpc::WhipParticipantIceRestartResponse { ice_session_id, sdp_fragment })
            }
        }),
    ));
    let s = st.clone();
    hs.push((
        method("WHIPParticipant", "DeleteSession", &topic),
        typed(move |req: rpc::WhipParticipantDeleteSessionRequest| {
            let s = s.clone();
            async move {
                let room = req.room.clone();
                s.exec(s.shard_for(&room), move |e, now| e.whip_delete(&req.room, &req.participant_identity, &req.participant_id, now))
                    .await
                    .ok_or_else(shard_gone)?
                    .map_err(crate::whip::whip_psrpc_err)?;
                Ok(Empty {})
            }
        }),
    ));
    hs
}

/// PerformRpc in a room of this node. An RPC to a forwarded participant's
/// mirror runs against the source participant, in its room (this node or
/// another).
pub(crate) async fn perform_rpc(st: &Rc<ShardState>, mut req: pb::PerformRpcRequest) -> Result<pb::PerformRpcResponse, Error> {
    let (r, i) = (req.room.clone(), req.destination_identity.clone());
    if let Some(src) = st.exec(st.shard_for(&r), move |e, _| e.mirror_source(&r, &i)).await.flatten() {
        req.room = src;
        match st.route_room(&req.room, false).await {
            crate::cluster::Route::Local => {}
            crate::cluster::Route::NotFound => return Err(Error::new(Code::NotFound, "room not found")),
            crate::cluster::Route::Peer(node) => {
                let topic = participant_topic_on(st, &req.room, &req.destination_identity, &node);
                return call(st, "Participant", "PerformRpc", topic, &req).await;
            }
            crate::cluster::Route::Unavailable => return Err(Error::new(Code::Unavailable, "room routing unavailable")),
            crate::cluster::Route::Remote(_) => {
                // a crabkit owner reached directly: still a psrpc call here
                let node = st.room_owner_or_claim(&req.room).await.unwrap_or_default();
                let topic = participant_topic_on(st, &req.room, &req.destination_identity, &node);
                return call(st, "Participant", "PerformRpc", topic, &req).await;
            }
        }
    }
    let name = req.room.clone();
    let rx = on_room(st, &name, move |e, now| e.perform_rpc(&req, now)).await?;
    match rx.recv_async().await {
        Ok(Ok(payload)) => Ok(pb::PerformRpcResponse { payload }),
        Ok(Err(e)) => {
            let code = match e.twirp_code() {
                "canceled" => Code::Canceled,
                "unavailable" => Code::Unavailable,
                "malformed" => Code::MalformedRequest,
                "invalid_argument" => Code::InvalidArgument,
                "not_found" => Code::NotFound,
                "unimplemented" => Code::Unimplemented,
                _ => Code::Internal,
            };
            Err(Error::new(code, e.to_string()))
        }
        Err(_) => Err(shard_gone()),
    }
}

/// `WHIP.Create` from a livekit-server signal node.
async fn whip_create(st: Rc<ShardState>, req: rpc::WhipCreateRequest) -> Result<rpc::WhipCreateResponse, Error> {
    let ss = req.start_session.ok_or_else(|| Error::new(Code::MalformedRequest, "missing start session"))?;
    let mut params = crate::relay::join_params(&st, &ss)?;
    params.single_pc = true;
    params.disable_ice_lite = true;
    let (room, identity) = (params.room.clone(), params.grants.identity.clone());
    let shard = st.shard_for(&room);
    let wanted: std::collections::HashMap<String, Vec<String>> =
        req.subscribed_participant_tracks.into_iter().map(|(k, v)| (k, v.track_names)).collect();
    // the requested tracks must exist to be in the answer (as on the local path)
    if !wanted.is_empty() {
        loop {
            let (r, w) = (room.clone(), wanted.clone());
            if st.exec(shard, move |e, _| e.tracks_published(&r, &w)).await.unwrap_or(false) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
    let offer = req.offer_sdp;
    let created = st
        .exec(shard, move |e, now| e.whip_create(params, offer, now))
        .await
        .ok_or_else(shard_gone)?
        .map_err(crate::whip::whip_psrpc_err)?;
    if req.from_ingress {
        let (st, sid) = (st.clone(), created.participant_sid.clone());
        tokio::task::spawn_local(crate::whip::notify_ingress(st, room, identity, sid));
    }
    Ok(rpc::WhipCreateResponse {
        answer_sdp: created.answer,
        participant_id: created.participant_sid,
        ice_servers: created.ice_servers,
        ice_session_id: created.ice_session_id,
    })
}

/// Core 0: the node-addressed services (after the bus is up).
pub async fn start(st: &Rc<ShardState>) {
    let Some(bus) = bus_of(st) else { return };
    let node = st.svc.node_id.clone();
    let s = st.clone();
    let create = typed(move |req: pb::CreateRoomRequest| {
        let s = s.clone();
        async move { crate::psrpc::create_room_with_egress(&s, req).await }
    });
    if let Err(e) = bus.register(method("RoomManager", "CreateRoom", &node), None, create).await {
        tracing::error!("psrpc: RoomManager registration failed: {e}");
    }
    let s = st.clone();
    let whip = typed(move |req: rpc::WhipCreateRequest| whip_create(s.clone(), req));
    if let Err(e) = bus.register(method("WHIP", "Create", &node), None, whip).await {
        tracing::error!("psrpc: WHIP registration failed: {e}");
    }
    crate::relay::start(st, &bus).await;
    if st.svc.keyspace.native() {
        // native layout: the room, participant and WHIP services of every
        // room on this node answer on one node-addressed topic each, so the
        // subscription count does not grow with participants and joins and
        // leaves cost no SUBSCRIBE/UNSUBSCRIBE round trips
        let mut hs = room_handlers(st, &node);
        hs.extend(participant_handlers(st, &node));
        for (m, h) in hs {
            if let Err(e) = bus.register(m.clone(), None, h).await {
                tracing::error!(service = m.service, method = m.method, "psrpc register: {e}");
            }
        }
    }
}

/// psrpc topic of `room`'s room-level services on its owner `node`.
pub fn room_topic(st: &ShardState, room: &str, node: &str) -> String {
    if st.svc.keyspace.native() { node.to_owned() } else { room.to_owned() }
}

/// psrpc topic of a participant's services on the room's owner `node`.
pub fn participant_topic_on(st: &ShardState, room: &str, identity: &str, node: &str) -> String {
    if st.svc.keyspace.native() { node.to_owned() } else { participant_topic(room, identity) }
}

// ---------------------------------------------------------------- client side

/// Call a node service of a room that lives on a livekit-server node, with
/// LiveKit's client retry policy.
pub async fn call<Req, Resp>(
    st: &Rc<ShardState>,
    service: &'static str,
    method: &'static str,
    topic: String,
    req: &Req,
) -> Result<Resp, Error>
where
    Req: Message,
    Resp: Message + Default + Send + 'static,
{
    let body = req.encode_to_vec();
    let opts = st.psrpc_opts();
    let raw = st
        .with_bus(move |_, bus| async move { bus.request(service, method, &[&topic], &body, &opts).await.map(|b| b.to_vec()) })
        .await?;
    Resp::decode(raw.as_slice()).map_err(|e| Error::new(Code::Internal, e.to_string()))
}

/// Whether `room_participants:<room>` lists `identity` (livekit
/// `HasParticipant`; a store failure counts as present).
pub async fn has_participant(st: &Rc<ShardState>, room: &str, identity: &str) -> bool {
    let Some(redis) = &st.redis else { return true };
    !matches!(redis.hget(&st.svc.keyspace.participants_key(room), identity).await, Ok(None))
}
