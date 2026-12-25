//! psrpc wiring: the bus (core 0), the IOInfo server, and the egress launcher
//! (livekit-server `egressLauncher`).
//!
//! The pub/sub connection lives on core 0, like the agent registry; other
//! cores hand their psrpc calls to it ([`ShardState::with_bus`]). Store
//! reads and writes use each core's own Redis client.

use std::future::Future;
use std::rc::Rc;
use std::time::Duration;

use crabkit_proto::{self as pb, Message, rpc};
use crabkit_psrpc::{Bus, Code, Error, RequestOpts, Selection};
use crabkit_rt::ShardId;

use crate::ctx::ShardState;

impl ShardState {
    /// Run `f` with the psrpc bus on core 0 and return its result here.
    pub async fn with_bus<R, F, Fut>(self: &Rc<Self>, f: F) -> Result<R, Error>
    where
        R: Send + 'static,
        F: FnOnce(Rc<ShardState>, Bus) -> Fut + Send + 'static,
        Fut: Future<Output = Result<R, Error>> + 'static,
    {
        if self.id.index() == 0 {
            let bus = self.bus.borrow().clone().ok_or_else(|| crabkit_io::not_connected("psrpc"))?;
            return f(self.clone(), bus).await;
        }
        let (tx, rx) = crossfire::oneshot::oneshot::<Result<R, Error>>();
        self.post(ShardId(0), move |st| {
            let st = st.clone();
            tokio::task::spawn_local(async move {
                let bus = st.bus.borrow().clone();
                let r = match bus {
                    Some(bus) => f(st, bus).await,
                    None => Err(crabkit_io::not_connected("psrpc")),
                };
                tx.send(r);
            });
        });
        rx.recv_async().await.map_err(|_| Error::new(Code::Unavailable, "shard unavailable"))?
    }

    pub fn io(&self) -> Result<&Rc<crabkit_io::Io>, Error> {
        self.io.as_ref().ok_or_else(|| crabkit_io::not_connected("egress"))
    }

    /// LiveKit `ClientParams` defaults from the `psrpc:` config.
    pub fn psrpc_opts(&self) -> RequestOpts {
        let p = &self.svc.config.psrpc;
        let mut o = RequestOpts::claimed(p.timeout);
        o.attempts = p.max_attempts.max(1);
        o.backoff = p.backoff;
        o
    }
}

/// Start the bus and the IOInfo server on core 0 (Redis configured).
pub async fn start(st: &Rc<ShardState>) {
    let (Some(redis), Some(io)) = (st.redis.clone(), st.io.clone()) else { return };
    let c = &st.svc.config.psrpc.compression;
    let compress =
        crabkit_psrpc::Compress { quality: c.quality, threshold: c.threshold, max_size: c.max_decompressed_size };
    // native layout: services only crabkit nodes speak go over sharded
    // pub/sub; those LiveKit's egress/ingress/SIP workers use stay classic
    let sharded = st.svc.keyspace.native().then_some(internal_service as fn(&str) -> bool);
    let bus = Bus::with_sharding(redis, Some(&st.svc.node_id), compress, sharded);
    *st.bus.borrow_mut() = Some(bus.clone());
    match crabkit_io::server::register(&bus, &io).await {
        Ok(()) => tracing::info!("psrpc: serving IOInfo"),
        Err(e) => tracing::error!("psrpc: IOInfo registration failed: {e}"),
    }
    tokio::task::spawn_local(crabkit_io::server::housekeeping(io));
    crate::agents::cluster::start(st).await;
    crate::nodes::start(st).await;
}

/// psrpc services between crabkit nodes only (no LiveKit worker or
/// livekit-server talks them in a native-layout cluster).
fn internal_service(service: &str) -> bool {
    matches!(
        service,
        "Signal" | "RoomManager" | "Room" | "Participant" | "WHIP" | "WHIPParticipant" | "AgentInternal" | "AgentDispatchInternal"
    )
}

/// Create a room and, if this created it, start the room composite egress of
/// its `RoomEgress` (livekit-server `getOrCreateRoom`). As in livekit-server,
/// where this runs inside the room manager RPC, the egress start is bounded by
/// the psrpc timeout; without Redis there is no egress service and the room is
/// created without it.
pub async fn create_room_with_egress(st: &Rc<ShardState>, mut req: pb::CreateRoomRequest) -> Result<pb::Room, Error> {
    let composite = req.egress.as_mut().and_then(|e| e.room.take());
    let name = req.name.clone();
    let (room, created) = st
        .exec(st.shard_for(&name), move |e, now| e.create_room_ext(&req, now))
        .await
        .ok_or_else(|| Error::new(Code::Unavailable, "shard unavailable"))?;
    if let (true, Some(mut rc)) = (created, composite) {
        if st.io.is_none() {
            tracing::warn!(room = %name, "room composite egress requested, but there is no egress service (Redis required)");
            return Ok(room);
        }
        rc.room_name = name;
        let req = rpc::StartEgressRequest {
            request: Some(rpc::start_egress_request::Request::RoomComposite(rc)),
            room_id: room.sid.clone(),
            ..Default::default()
        };
        match tokio::time::timeout(st.svc.config.psrpc.timeout, start_egress(st, req)).await {
            Ok(r) => {
                r?;
            }
            Err(_) => return Err(Error::no_response()),
        }
    }
    Ok(room)
}

pub fn room_not_found() -> Error {
    Error::new(Code::NotFound, "requested room does not exist")
}

/// Room sid by name: the local engine first, then the cluster `rooms` hash.
async fn room_sid(st: &Rc<ShardState>, name: &str) -> Result<String, Error> {
    let n = name.to_owned();
    if let Some(Some(room)) = st.exec(st.shard_for(name), move |e, _| e.room_info(&n)).await {
        return Ok(room.sid);
    }
    let redis = st.redis.as_ref().ok_or_else(|| crabkit_io::not_connected("egress"))?;
    match st.svc.keyspace.room_info(redis, name).await.map_err(Error::from)? {
        Some(r) => Ok(r.sid),
        None => Err(room_not_found()),
    }
}

/// The room a start request names (none for web egress).
fn request_room(req: &rpc::StartEgressRequest) -> &str {
    use rpc::start_egress_request::Request as R;
    match &req.request {
        Some(R::RoomComposite(r)) => &r.room_name,
        Some(R::Participant(r)) => &r.room_name,
        Some(R::TrackComposite(r)) => &r.room_name,
        Some(R::Track(r)) => &r.room_name,
        Some(R::Egress(r)) => &r.room_name,
        Some(R::Web(_)) | Some(R::Replay(_)) | None => "",
    }
}

/// livekit-server `egressLauncher.StartEgress`: pick an egress worker
/// (highest affinity, short-circuited), then record and announce the egress.
pub async fn start_egress(st: &Rc<ShardState>, mut req: rpc::StartEgressRequest) -> Result<pb::EgressInfo, Error> {
    let io = st.io()?.clone();
    if req.egress_id.is_empty() {
        req.egress_id = crabkit_io::guid("EG_");
    }
    if req.room_id.is_empty() {
        let room = request_room(&req).to_owned();
        if !room.is_empty() {
            req.room_id = room_sid(st, &room).await?;
        }
    }
    let mut opts = st.psrpc_opts();
    // rpc.NewEgressClient: >= 10 s doubling per attempt, 3 attempts with a
    // jittered 1 s exponential wait, inside the default retry policy
    opts.outer_attempts = opts.attempts;
    opts.timeout = opts.timeout.max(Duration::from_secs(10));
    opts.attempts = 3;
    opts.double_timeout = true;
    opts.retry_wait = Duration::from_secs(1);
    opts.retry_exhausted = true;
    opts.selection = Selection {
        max_affinity: 1.0,
        affinity_timeout: Duration::from_secs(1),
        short_circuit: Duration::from_millis(500),
        ..Selection::AFFINITY
    };
    let body = req.encode_to_vec();
    let raw = st
        .with_bus(move |_, bus| async move { bus.request("EgressInternal", "StartEgress", &[""], &body, &opts).await })
        .await?;
    let info = pb::EgressInfo::decode(raw).map_err(|e| Error::new(Code::MalformedResponse, e.to_string()))?;
    if let Err(e) = io.io_create_egress(info.clone()).await {
        tracing::error!(egress = %info.egress_id, "failed to create egress: {e}");
    }
    Ok(info)
}

/// A claimed RPC to the egress/ingress handling `topic` (LiveKit retries).
pub async fn handler_rpc(
    st: &Rc<ShardState>,
    service: &'static str,
    method: &'static str,
    topic: String,
    body: Vec<u8>,
) -> Result<bytes::Bytes, Error> {
    let opts = st.psrpc_opts();
    st.with_bus(move |_, bus| async move { bus.request(service, method, &[&topic], &body, &opts).await }).await
}

/// Auto egress requested by a room (participant / track egress, or a room
/// composite from the room config). Failures of participant and track egress
/// are reported as `egress_ended` with `EGRESS_FAILED`, as in LiveKit.
pub fn launch_auto_egress(st: &Rc<ShardState>, req: rpc::StartEgressRequest) {
    let st = st.clone();
    tokio::task::spawn_local(async move {
        let failed_info = |e: &Error| {
            use rpc::start_egress_request::Request as R;
            let request = match &req.request {
                Some(R::Participant(p)) => Some(pb::egress_info::Request::Participant(p.clone())),
                Some(R::Track(t)) => Some(pb::egress_info::Request::Track(t.clone())),
                _ => None,
            }?;
            Some(pb::EgressInfo {
                room_id: req.room_id.clone(),
                room_name: request_room(&req).to_owned(),
                status: pb::EgressStatus::EgressFailed as i32,
                error: e.msg.clone(),
                request: Some(request),
                ..Default::default()
            })
        };
        let r = match st.io() {
            Ok(_) => start_egress(&st, req.clone()).await,
            Err(_) => Err(Error::new(Code::Unknown, "egress launcher not found")),
        };
        if let Err(e) = r {
            tracing::error!(room = request_room(&req), "failed to launch auto egress: {e}");
            if let (Some(info), Some(io)) = (failed_info(&e), st.io.as_ref()) {
                io.egress_webhook("egress_ended", &info);
            } else if let Some(info) = failed_info(&e) {
                // no Redis: still tell the webhook listeners
                let ev = pb::WebhookEvent {
                    event: "egress_ended".into(),
                    id: crabkit_io::guid("EV_"),
                    created_at: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map_or(0, |d| d.as_secs() as i64),
                    room: Some(pb::Room { sid: info.room_id.clone(), name: info.room_name.clone(), ..Default::default() }),
                    egress_info: Some(info),
                    ..Default::default()
                };
                st.webhooks.notify(ev);
            }
        }
    });
}
