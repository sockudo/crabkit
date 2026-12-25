//! Agent workers (LiveKit Agents protocol on `/agent`) and job assignment.
//!
//! Workers are registered on shard 0, whatever shard accepted their socket.
//! Rooms on any shard post [`LaunchRequest`]s here; jobs are offered to
//! workers weighted by spare capacity (`1 - load`), as in LiveKit, and the
//! started jobs are recorded back on the room's shard.

use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crabkit_auth::{AccessToken, ClaimGrants, Verified, VideoGrant};
use crabkit_http::{Conn, Request, Response, ws};
use crabkit_proto::{self as pb, Message};
use crabkit_protojson::Style;
use crabkit_rtc::queue::LocalQueue;
use crabkit_rtc::{LaunchRequest, TerminateReason};
use rustc_hash::FxHashMap;

use crate::ctx::{Handoff, ShardMsg, ShardState};

const REGISTER_TIMEOUT: Duration = Duration::from_secs(10);
const ASSIGN_TIMEOUT: Duration = Duration::from_secs(10);
/// agent protocol version reported to workers
const AGENT_PROTOCOL: i32 = 2;
const AGENT_NAME_ATTR: &str = "lk.agent_name";
const JOB_ATTEMPT_ATTR: &str = "lk.agent.job_attempt";

use pb::server_message::Message as Out;
use pb::worker_message::Message as In;

fn unix_nanos() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos() as i64)
}

/// One connected worker.
pub struct Worker {
    id: String,
    agent_name: String,
    namespace: String,
    job_type: i32,
    deployment: String,
    permissions: pb::ParticipantPermission,
    api_key: String,
    out: LocalQueue<pb::ServerMessage>,
    status: Cell<i32>,
    load: Cell<f32>,
    status_seq: Cell<u64>,
    jobs: RefCell<FxHashMap<String, pb::Job>>,
    pending: RefCell<FxHashMap<String, crossfire::oneshot::TxOneshot<pb::AvailabilityResponse>>>,
}

impl Worker {
    fn send(&self, m: Out) {
        self.out.push(pb::ServerMessage { message: Some(m) });
    }

    fn available(&self) -> bool {
        self.status.get() == pb::WorkerStatus::WsAvailable as i32
    }
}

/// Node-wide worker registry (lives on shard 0).
#[derive(Default)]
pub struct Registry {
    workers: FxHashMap<String, Rc<Worker>>,
    job_worker: FxHashMap<String, String>,
    /// cluster: which agents the cluster's workers serve (CheckEnabled)
    enabled: Option<(Instant, cluster::Enabled)>,
}

// ------------------------------------------------------------------- entry

/// `GET /agent`: authenticate, then serve the worker on shard 0.
pub async fn handle(st: Rc<ShardState>, conn: Conn, req: Request, remote: SocketAddr) {
    if !req.is_websocket_upgrade() {
        conn.respond(Response::text(404, ""));
        return;
    }
    let v = match crate::auth::authenticate(&st.svc, &req) {
        Ok(Some(v)) if v.grants.video().agent => v,
        Ok(_) => {
            conn.respond(Response::text(401, "permissions denied"));
            return;
        }
        Err(r) => {
            conn.respond(r);
            return;
        }
    };
    let home = crabkit_rt::ShardId(0);
    if st.id == home {
        serve(st, conn, req, v, remote).await;
        return;
    }
    let h = Handoff { conn, req, verified: v, remote };
    let _ = st.mesh.send(home, ShardMsg::Agent(Box::new(h)));
}

pub async fn serve_handoff(st: Rc<ShardState>, h: Handoff) {
    serve(st, h.conn, h.req, h.verified, h.remote).await;
}

async fn serve(st: Rc<ShardState>, mut conn: Conn, req: Request, v: Verified, remote: SocketAddr) {
    let Some(handshake) = ws::handshake_response(&req) else {
        conn.respond(Response::text(400, "invalid websocket handshake"));
        return;
    };
    let Ok((stream, buffered)) = conn.upgrade(handshake).await else {
        return;
    };
    let (mut reader, mut writer) = ws::into_split(stream, buffered, 1 << 20);
    let json = Rc::new(Cell::new(false));
    // a worker that stops reading is closed rather than buffered forever
    let out: LocalQueue<pb::ServerMessage> = LocalQueue::bounded(
        crabkit_rtc::queue::QueueLimits::reliable(4096, 16 << 20),
        crabkit_proto::Message::encoded_len,
    );
    let writer_task = {
        let (out, json) = (out.clone(), json.clone());
        tokio::task::spawn_local(async move {
            let mut batch = Vec::new();
            while out.drain_into(&mut batch).await {
                for m in batch.drain(..) {
                    let res = if json.get() {
                        match crabkit_protojson::to_vec(&m, Style::Compact) {
                            Ok(b) => writer.send_text(String::from_utf8(b).unwrap_or_default()).await,
                            Err(_) => continue,
                        }
                    } else {
                        writer.send_binary(m.encode_to_vec().into()).await
                    };
                    if res.is_err() {
                        return;
                    }
                }
            }
            let _ = writer.close(1000, "").await;
        })
    };

    // registration (pings are answered meanwhile)
    let deadline = Instant::now() + REGISTER_TIMEOUT;
    let reg = loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(left, next_message(&mut reader, &json)).await {
            Ok(Some(In::Register(r))) => break r,
            Ok(Some(In::Ping(p))) => {
                out.push(pong(&p));
            }
            Ok(Some(_)) => continue,
            _ => {
                out.close();
                let _ = writer_task.await;
                return;
            }
        }
    };
    if pb::JobType::try_from(reg.r#type).is_err() {
        out.close();
        let _ = writer_task.await;
        return;
    }
    let worker = Rc::new(Worker {
        id: crabkit_rtc::ids::new_id("AW_"),
        agent_name: reg.agent_name.clone(),
        namespace: reg.namespace.clone().unwrap_or_default(),
        job_type: reg.r#type,
        deployment: reg.deployment.clone(),
        permissions: reg.allowed_permissions.clone().unwrap_or(pb::ParticipantPermission {
            can_subscribe: true,
            can_publish: true,
            can_publish_data: true,
            can_update_metadata: true,
            ..Default::default()
        }),
        api_key: v.api_key.clone(),
        out: out.clone(),
        status: Cell::new(pb::WorkerStatus::WsAvailable as i32),
        load: Cell::new(0.0),
        status_seq: Cell::new(0),
        jobs: RefCell::default(),
        pending: RefCell::default(),
    });
    let mut info = st.shard.engine.borrow().server_info();
    info.agent_protocol = AGENT_PROTOCOL;
    worker.send(Out::Register(pb::RegisterWorkerResponse {
        worker_id: worker.id.clone(),
        server_info: Some(info),
        ..Default::default()
    }));
    st.agents.borrow_mut().workers.insert(worker.id.clone(), worker.clone());
    st.svc.agent_workers.fetch_add(1, Ordering::AcqRel);
    tracing::info!(
        worker = %worker.id, agent_name = %worker.agent_name, job_type = worker.job_type, %remote, "agent worker registered"
    );
    cluster::worker_registered(&st, &worker).await;

    while let Some(m) = next_message(&mut reader, &json).await {
        match m {
            In::Register(_) => {}
            In::Ping(p) => {
                out.push(pong(&p));
            }
            In::Availability(a) => {
                if let Some(tx) = worker.pending.borrow_mut().remove(&a.job_id) {
                    tx.send(a);
                }
            }
            In::UpdateWorker(u) => {
                if u.seq != 0 {
                    if u.seq <= worker.status_seq.get() {
                        continue;
                    }
                    worker.status_seq.set(u.seq);
                }
                if let Some(s) = u.status {
                    worker.status.set(s);
                }
                worker.load.set(u.load);
            }
            In::UpdateJob(u) => update_job(&st, &worker, u),
            In::SimulateJob(sim) => {
                let job_type = if sim.participant.is_some() { pb::JobType::JtPublisher } else { pb::JobType::JtRoom };
                let job = pb::Job {
                    id: crabkit_rtc::ids::new_id("AJ_"),
                    r#type: job_type as i32,
                    room: sim.room,
                    participant: sim.participant,
                    namespace: worker.namespace.clone(),
                    agent_name: worker.agent_name.clone(),
                    ..Default::default()
                };
                let (st, worker) = (st.clone(), worker.clone());
                tokio::task::spawn_local(async move {
                    let _ = assign(&st, &worker, job).await;
                });
            }
            In::MigrateJob(_) => {}
            In::CreateJobToken(r) => worker.send(Out::CreateJobToken(pb::CreateJobTokenResponse {
                request_id: r.request_id,
                error: "job tokens are not supported by this server".into(),
                ..Default::default()
            })),
        }
    }

    // deregister
    st.agents.borrow_mut().workers.remove(&worker.id);
    {
        let mut reg = st.agents.borrow_mut();
        for job in worker.jobs.borrow().keys() {
            reg.job_worker.remove(job);
        }
    }
    cluster::worker_deregistered(&st, &worker);
    st.svc.agent_workers.fetch_sub(1, Ordering::AcqRel);
    tracing::info!(worker = %worker.id, "agent worker closed");
    out.close();
    let _ = writer_task.await;
}

/// Next worker message (protobuf or JSON frames, like `/rtc`).
async fn next_message(reader: &mut ws::WsReader, json: &Cell<bool>) -> Option<In> {
    loop {
        let msg = match reader.next().await? {
            Ok(ws::Message::Binary(b)) => {
                json.set(false);
                pb::WorkerMessage::decode(b.as_ref()).ok()
            }
            Ok(ws::Message::Text(t)) => {
                json.set(true);
                crabkit_protojson::from_slice::<pb::WorkerMessage>(t.as_ref()).ok()
            }
            Ok(ws::Message::Close(_)) | Err(_) => return None,
            Ok(_) => continue,
        };
        if let Some(m) = msg.and_then(|m| m.message) {
            return Some(m);
        }
    }
}

fn pong(p: &pb::WorkerPing) -> pb::ServerMessage {
    pb::ServerMessage {
        message: Some(Out::Pong(pb::WorkerPong {
            last_timestamp: p.timestamp,
            timestamp: (unix_nanos() / 1_000_000),
        })),
    }
}

fn update_job(st: &ShardState, w: &Worker, u: pb::UpdateJobStatus) {
    let ended = u.status == pb::JobStatus::JsSuccess as i32 || u.status == pb::JobStatus::JsFailed as i32;
    let mut jobs = w.jobs.borrow_mut();
    let Some(job) = jobs.get_mut(&u.job_id) else { return };
    let state = job.state.get_or_insert_with(Default::default);
    let now = unix_nanos();
    state.updated_at = now.max(state.updated_at + 1);
    state.status = u.status;
    state.error = u.error;
    if ended {
        state.ended_at = now;
        jobs.remove(&u.job_id);
        st.agents.borrow_mut().job_worker.remove(&u.job_id);
        cluster::job_ended(st, &u.job_id);
    }
}

// --------------------------------------------------------------- dispatch

/// Offer `job` to `w` and, if accepted, assign it.
/// Returns the job with its state (`None` = not taken).
async fn assign(st: &Rc<ShardState>, w: &Rc<Worker>, mut job: pb::Job) -> Result<pb::Job, bool> {
    let now = unix_nanos();
    let state = job.state.get_or_insert_with(Default::default);
    state.worker_id = w.id.clone();
    state.updated_at = now;
    state.started_at = now;
    state.status = pb::JobStatus::JsRunning as i32;
    let (tx, rx) = crossfire::oneshot::oneshot();
    if w.pending.borrow_mut().insert(job.id.clone(), tx).is_some() {
        return Err(false);
    }
    w.send(Out::Availability(pb::AvailabilityRequest { job: Some(job.clone()), resuming: false }));
    let res = tokio::time::timeout(ASSIGN_TIMEOUT, rx.recv_async()).await;
    w.pending.borrow_mut().remove(&job.id);
    let res = match res {
        Ok(Ok(r)) => r,
        // timeout or worker gone: try another worker
        _ => return Err(true),
    };
    let state = job.state.get_or_insert_with(Default::default);
    if res.terminate {
        state.ended_at = unix_nanos();
        state.status = pb::JobStatus::JsSuccess as i32;
        return Ok(job);
    }
    if !res.available {
        return Err(true);
    }
    state.accepted_at = unix_nanos();
    state.participant_identity = res.participant_identity.clone();
    let mut attributes = res.participant_attributes.clone();
    attributes.insert(AGENT_NAME_ATTR.into(), w.agent_name.clone());
    attributes.insert(JOB_ATTEMPT_ATTR.into(), format!("{}:{}", job.id, state.started_at));
    let room = job.room.as_ref().map(|r| r.name.clone()).unwrap_or_default();
    let Some(secret) = st.svc.secrets.get(&w.api_key) else { return Err(false) };
    let p = &w.permissions;
    let grants = ClaimGrants {
        identity: res.participant_identity.clone(),
        name: res.participant_name.clone(),
        kind: "agent".into(),
        metadata: res.participant_metadata.clone(),
        attributes: Some(attributes),
        video: Some(VideoGrant {
            room_join: true,
            agent: true,
            room,
            can_subscribe: Some(p.can_subscribe),
            can_publish: Some(p.can_publish),
            can_publish_data: Some(p.can_publish_data),
            hidden: p.hidden,
            can_update_own_metadata: Some(p.can_update_metadata),
            can_subscribe_metrics: Some(p.can_subscribe_metrics),
            ..VideoGrant::EMPTY
        }),
        ..Default::default()
    };
    let token = AccessToken::new(w.api_key.clone(), secret.clone())
        .identity(res.participant_identity.clone())
        .grants(grants)
        .ttl(Duration::from_secs(3600))
        .to_jwt();
    let state = job.state.get_or_insert_with(Default::default);
    state.assigned_at = unix_nanos();
    w.jobs.borrow_mut().insert(job.id.clone(), job.clone());
    st.agents.borrow_mut().job_worker.insert(job.id.clone(), w.id.clone());
    w.send(Out::Assignment(pb::JobAssignment { job: Some(job.clone()), url: None, token }));
    Ok(job)
}

/// Weighted pick among available workers for a key, skipping `tried`.
fn pick(st: &ShardState, req: &LaunchRequest, namespace: &str, tried: &[String]) -> Option<Rc<Worker>> {
    let reg = st.agents.borrow();
    let cands: Vec<(Rc<Worker>, f32)> = reg
        .workers
        .values()
        .filter(|w| {
            w.agent_name == req.dispatch.agent_name
                && w.job_type == req.job_type as i32
                && w.deployment == req.dispatch.deployment
                && w.namespace == namespace
                && w.available()
                && !tried.contains(&w.id)
        })
        .map(|w| (w.clone(), (1.0 - w.load.get()).max(0.0)))
        .collect();
    let sum: f32 = cands.iter().map(|(_, l)| l).sum();
    if sum <= 0.0 {
        return None;
    }
    let mut x = fastrand::f32() * sum;
    for (w, l) in &cands {
        x -= l;
        if x <= 0.0 {
            return Some(w.clone());
        }
    }
    cands.last().map(|(w, _)| w.clone())
}

/// Shard 0: start the jobs of `reqs` and record them on `origin`.
pub async fn launch(st: Rc<ShardState>, reqs: Vec<LaunchRequest>, origin: crabkit_rt::ShardId) {
    for req in reqs {
        // one job per namespace among matching workers (namespaces are deprecated)
        let mut namespaces: Vec<String> = st
            .agents
            .borrow()
            .workers
            .values()
            .filter(|w| w.agent_name == req.dispatch.agent_name && w.job_type == req.job_type as i32)
            .map(|w| w.namespace.clone())
            .collect();
        namespaces.sort();
        namespaces.dedup();
        let mut started = Vec::new();
        for ns in namespaces {
            let base = pb::Job {
                id: crabkit_rtc::ids::new_id("AJ_"),
                dispatch_id: req.dispatch.id.clone(),
                r#type: req.job_type as i32,
                room: Some(req.room.clone()),
                participant: req.participant.clone(),
                namespace: ns.clone(),
                metadata: req.dispatch.metadata.clone(),
                agent_name: req.dispatch.agent_name.clone(),
                deployment: req.dispatch.deployment.clone(),
                attributes: req.dispatch.attributes.clone(),
                thread_id: req.dispatch.thread_id.clone(),
                created_at: unix_nanos(),
                ..Default::default()
            };
            let mut tried = Vec::new();
            while let Some(w) = pick(&st, &req, &ns, &tried) {
                tried.push(w.id.clone());
                match assign(&st, &w, base.clone()).await {
                    Ok(job) => {
                        tracing::info!(job = %job.id, worker = %w.id, room = %req.room.name, "assigned agent job");
                        started.push(job);
                        break;
                    }
                    Err(true) => continue,
                    Err(false) => break,
                }
            }
        }
        if started.is_empty() {
            continue;
        }
        let (room, dispatch) = (req.room.name.clone(), req.dispatch.id.clone());
        st.post(origin, move |st| {
            st.shard.engine.borrow_mut().record_agent_jobs(&room, &dispatch, started);
        });
    }
}

/// Shard 0: stop jobs.
pub fn terminate(st: &ShardState, jobs: Vec<(String, TerminateReason)>) {
    for (job_id, reason) in jobs {
        let Some(wid) = st.agents.borrow_mut().job_worker.remove(&job_id) else { continue };
        let Some(w) = st.agents.borrow().workers.get(&wid).cloned() else { continue };
        w.send(Out::Termination(pb::JobTermination { job_id: job_id.clone() }));
        let (status, error) = match reason {
            TerminateReason::AgentLeftRoom => (pb::JobStatus::JsFailed, "agent worker left the room"),
            TerminateReason::Requested => (pb::JobStatus::JsSuccess, ""),
        };
        update_job(st, &w, pb::UpdateJobStatus { job_id, status: status as i32, error: error.into(), ..Default::default() });
    }
}

// ---------------------------------------------------------------- cluster

/// Dispatch across nodes over psrpc (`rpc.AgentInternal`, as livekit-server):
/// every node with workers serves `JobRequest` on
/// `[agent topic, job type]` (bidding its spare capacity) and
/// `JobTerminate` per running job, answers `CheckEnabled`, and announces new
/// workers on `WorkerRegistered`. Rooms ask the whole cluster, so local and
/// remote workers (crabkit's or livekit-server's) are used alike.
pub mod cluster {
    use super::*;
    use crabkit_proto::rpc;
    use crabkit_psrpc::{Code, Error, Method, RequestOpts, Selection};

    const SERVICE: &str = "AgentInternal";
    const TARGET_LOAD: f32 = 0.7;
    const ENABLED_TTL: Duration = Duration::from_secs(60);
    const CHECK_ENABLED_TIMEOUT: Duration = Duration::from_secs(5);

    /// What `CheckEnabled` reported, per job type: (namespaces, agent names).
    #[derive(Default, Clone)]
    pub struct Enabled {
        room: (Vec<String>, Vec<String>),
        publisher: (Vec<String>, Vec<String>),
        participant: (Vec<String>, Vec<String>),
    }

    fn type_topic(t: i32) -> &'static str {
        match pb::JobType::try_from(t) {
            Ok(pb::JobType::JtPublisher) => "publisher",
            Ok(pb::JobType::JtParticipant) => "participant",
            _ => "room",
        }
    }

    /// LiveKit `GetAgentTopic`.
    pub fn agent_topic(name: &str, namespace: &str, deployment: &str) -> String {
        let mut t = if name.is_empty() {
            namespace.to_owned()
        } else if namespace.is_empty() {
            name.to_owned()
        } else {
            format!("{name}_{namespace}")
        };
        if !deployment.is_empty() {
            t.push('_');
            t.push_str(deployment);
        }
        t
    }

    fn job_request_method(w: &Worker) -> Method {
        Method {
            service: SERVICE,
            method: "JobRequest",
            topic: vec![agent_topic(&w.agent_name, &w.namespace, &w.deployment), type_topic(w.job_type).to_owned()],
            queue: false,
            require_claim: true,
        }
    }

    fn terminate_method(job_id: &str) -> Method {
        Method { service: SERVICE, method: "JobTerminate", topic: vec![job_id.to_owned()], queue: true, require_claim: true }
    }

    fn same_key(a: &Worker, b: &Worker) -> bool {
        a.agent_name == b.agent_name && a.namespace == b.namespace && a.job_type == b.job_type && a.deployment == b.deployment
    }

    fn matches(w: &Worker, job: &pb::Job) -> bool {
        w.agent_name == job.agent_name && w.namespace == job.namespace && w.job_type == job.r#type && w.deployment == job.deployment
    }

    /// Node start (shard 0, bus up): answer `CheckEnabled`, follow `WorkerRegistered`.
    pub async fn start(st: &Rc<ShardState>) {
        let Some(bus) = st.bus.borrow().clone() else { return };
        let weak = Rc::downgrade(st);
        let check = Method { service: SERVICE, method: "CheckEnabled", topic: Vec::new(), queue: false, require_claim: false };
        let r = bus
            .register(
                check,
                None,
                Rc::new(move |_| {
                    let weak = weak.clone();
                    Box::pin(async move {
                        let st = weak.upgrade().ok_or_else(|| Error::new(Code::Unavailable, "shutting down"))?;
                        Ok(local_enabled(&st).encode_to_vec())
                    })
                }),
            )
            .await;
        if let Err(e) = r {
            tracing::warn!("psrpc: AgentInternal.CheckEnabled registration failed: {e}");
        }
        let weak = Rc::downgrade(st);
        let r = bus
            .subscribe_event(
                SERVICE,
                "WorkerRegistered",
                &[""],
                Rc::new(move |_, _| {
                    if let Some(st) = weak.upgrade() {
                        st.agents.borrow_mut().enabled = None;
                    }
                }),
            )
            .await;
        if let Err(e) = r {
            tracing::warn!("psrpc: WorkerRegistered subscription failed: {e}");
        }
    }

    fn local_enabled(st: &ShardState) -> rpc::CheckEnabledResponse {
        let reg = st.agents.borrow();
        let mut r = rpc::CheckEnabledResponse::default();
        let (mut ns, mut names) = (Vec::new(), Vec::new());
        for w in reg.workers.values() {
            match pb::JobType::try_from(w.job_type) {
                Ok(pb::JobType::JtRoom) => r.room_enabled = true,
                Ok(pb::JobType::JtPublisher) => r.publisher_enabled = true,
                Ok(pb::JobType::JtParticipant) => r.participant_enabled = true,
                Err(_) => {}
            }
            ns.push(w.namespace.clone());
            names.push(w.agent_name.clone());
        }
        ns.sort();
        ns.dedup();
        names.sort();
        names.dedup();
        #[allow(deprecated)]
        {
            r.namespaces = ns;
        }
        r.agent_names = names;
        r
    }

    /// First worker of its kind on this node: serve its job requests and tell
    /// the cluster.
    pub async fn worker_registered(st: &Rc<ShardState>, w: &Rc<Worker>) {
        let Some(bus) = st.bus.borrow().clone() else { return };
        let first = st.agents.borrow().workers.values().filter(|o| same_key(o, w)).count() == 1;
        if !first {
            return;
        }
        let weak = Rc::downgrade(st);
        let affinity: crabkit_psrpc::Affinity = Rc::new(move |raw| {
            let (Some(st), Ok(job)) = (weak.upgrade(), pb::Job::decode(raw)) else { return -1.0 };
            st.agents
                .borrow()
                .workers
                .values()
                .filter(|w| matches(w, &job) && w.available())
                .map(|w| (TARGET_LOAD - w.load.get()).max(0.0))
                .sum()
        });
        let weak = Rc::downgrade(st);
        let handler: crabkit_psrpc::Handler = Rc::new(move |inc| {
            let weak = weak.clone();
            Box::pin(async move {
                let st = weak.upgrade().ok_or_else(|| Error::new(Code::Unavailable, "shutting down"))?;
                let job = pb::Job::decode(inc.request).map_err(|e| Error::new(Code::MalformedRequest, e.to_string()))?;
                job_request(&st, job).await.map(|r| r.encode_to_vec())
            })
        });
        if let Err(e) = bus.register(job_request_method(w), Some(affinity), handler).await {
            tracing::warn!(worker = %w.id, "psrpc: JobRequest registration failed: {e}");
            return;
        }
        if let Err(e) = bus.publish_event(SERVICE, "WorkerRegistered", &[""], "google.protobuf.Empty", &[]).await {
            tracing::warn!("psrpc: WorkerRegistered publish failed: {e}");
        }
        st.agents.borrow_mut().enabled = None;
    }

    /// Last worker of its kind gone: stop serving its job requests.
    pub fn worker_deregistered(st: &Rc<ShardState>, w: &Rc<Worker>) {
        let Some(bus) = st.bus.borrow().clone() else { return };
        for job in w.jobs.borrow().keys() {
            bus.unregister(&terminate_method(job));
        }
        if !st.agents.borrow().workers.values().any(|o| same_key(o, w)) {
            bus.unregister(&job_request_method(w));
        }
        st.agents.borrow_mut().enabled = None;
    }

    pub fn job_ended(st: &ShardState, job_id: &str) {
        if let Some(bus) = st.bus.borrow().clone() {
            bus.unregister(&terminate_method(job_id));
        }
    }

    /// `JobRequest` served here: offer the job to local workers (weighted by
    /// spare capacity), then serve its `JobTerminate`.
    async fn job_request(st: &Rc<ShardState>, job: pb::Job) -> Result<rpc::JobRequestResponse, Error> {
        let mut tried: Vec<String> = Vec::new();
        loop {
            let cand = {
                let reg = st.agents.borrow();
                let cands: Vec<(Rc<Worker>, f32)> = reg
                    .workers
                    .values()
                    .filter(|w| matches(w, &job) && w.available() && !tried.contains(&w.id))
                    .map(|w| (w.clone(), (1.0 - w.load.get()).max(0.0)))
                    .collect();
                let sum: f32 = cands.iter().map(|(_, l)| l).sum();
                if sum <= 0.0 {
                    None
                } else {
                    let mut x = fastrand::f32() * sum;
                    cands.iter().find(|(_, l)| {
                        x -= l;
                        x <= 0.0
                    }).or(cands.last()).map(|(w, _)| w.clone())
                }
            };
            let Some(w) = cand else {
                return Err(Error::new(Code::ResourceExhausted, "no workers available"));
            };
            tried.push(w.id.clone());
            match assign(st, &w, job.clone()).await {
                Ok(job) => {
                    let running = job.state.as_ref().is_some_and(|s| s.status == pb::JobStatus::JsRunning as i32);
                    if running {
                        tracing::info!(job = %job.id, worker = %w.id, "assigned agent job (cluster)");
                        register_terminate(st, &job.id).await;
                    }
                    return Ok(rpc::JobRequestResponse { state: job.state });
                }
                Err(true) => continue,
                Err(false) => return Err(Error::new(Code::Internal, "could not assign job")),
            }
        }
    }

    async fn register_terminate(st: &Rc<ShardState>, job_id: &str) {
        let Some(bus) = st.bus.borrow().clone() else { return };
        let weak = Rc::downgrade(st);
        let id = job_id.to_owned();
        let handler: crabkit_psrpc::Handler = Rc::new(move |inc| {
            let (weak, id) = (weak.clone(), id.clone());
            Box::pin(async move {
                let st = weak.upgrade().ok_or_else(|| Error::new(Code::Unavailable, "shutting down"))?;
                let req = rpc::JobTerminateRequest::decode(inc.request)
                    .map_err(|e| Error::new(Code::MalformedRequest, e.to_string()))?;
                let reason = if req.reason == rpc::JobTerminateReason::AgentLeftRoom as i32 {
                    TerminateReason::AgentLeftRoom
                } else {
                    TerminateReason::Requested
                };
                let state = terminate_local(&st, &id, reason).ok_or_else(|| Error::new(Code::NotFound, "no worker for jobID"))?;
                Ok(rpc::JobTerminateResponse { state: Some(state) }.encode_to_vec())
            })
        });
        if let Err(e) = bus.register(terminate_method(job_id), None, handler).await {
            tracing::warn!(job = job_id, "psrpc: JobTerminate registration failed: {e}");
        }
    }

    /// Terminate a job of a local worker; its last state.
    fn terminate_local(st: &ShardState, job_id: &str, reason: TerminateReason) -> Option<pb::JobState> {
        let wid = st.agents.borrow_mut().job_worker.remove(job_id)?;
        let w = st.agents.borrow().workers.get(&wid).cloned()?;
        let state = w.jobs.borrow().get(job_id).and_then(|j| j.state.clone());
        w.send(Out::Termination(pb::JobTermination { job_id: job_id.to_owned() }));
        let (status, error) = match reason {
            TerminateReason::AgentLeftRoom => (pb::JobStatus::JsFailed, "agent worker left the room"),
            TerminateReason::Requested => (pb::JobStatus::JsSuccess, ""),
        };
        update_job(st, &w, pb::UpdateJobStatus { job_id: job_id.to_owned(), status: status as i32, error: error.into(), ..Default::default() });
        let mut state = state.unwrap_or_default();
        state.status = status as i32;
        state.error = error.into();
        state.ended_at = unix_nanos();
        Some(state)
    }

    async fn enabled(st: &Rc<ShardState>) -> Enabled {
        if let Some((at, e)) = &st.agents.borrow().enabled
            && at.elapsed() < ENABLED_TTL {
                return e.clone();
            }
        let Some(bus) = st.bus.borrow().clone() else { return Enabled::default() };
        let body = rpc::CheckEnabledRequest::default().encode_to_vec();
        let res = bus
            .request_multi_settle(SERVICE, "CheckEnabled", &[], &body, CHECK_ENABLED_TIMEOUT, Some(Duration::from_millis(100)))
            .await
            .unwrap_or_default();
        let mut e = Enabled::default();
        let add = |dst: &mut (Vec<String>, Vec<String>), r: &rpc::CheckEnabledResponse| {
            #[allow(deprecated)]
            for n in &r.namespaces {
                if !dst.0.contains(n) {
                    dst.0.push(n.clone());
                }
            }
            for n in &r.agent_names {
                if !dst.1.contains(n) {
                    dst.1.push(n.clone());
                }
            }
        };
        for r in res.into_iter().flatten() {
            let Ok(r) = rpc::CheckEnabledResponse::decode(r) else { continue };
            if r.room_enabled {
                add(&mut e.room, &r);
            }
            if r.publisher_enabled {
                add(&mut e.publisher, &r);
            }
            if r.participant_enabled {
                add(&mut e.participant, &r);
            }
        }
        st.agents.borrow_mut().enabled = Some((Instant::now(), e.clone()));
        e
    }

    /// Shard 0: dispatch `reqs` to the cluster's workers (LiveKit
    /// `agentClient.LaunchJob`) and record the started jobs on `origin`.
    pub async fn launch(st: Rc<ShardState>, reqs: Vec<LaunchRequest>, origin: crabkit_rt::ShardId) {
        let Some(bus) = st.bus.borrow().clone() else { return };
        for req in reqs {
            let e = enabled(&st).await;
            let (namespaces, names) = match req.job_type {
                pb::JobType::JtPublisher => &e.publisher,
                pb::JobType::JtParticipant => &e.participant,
                _ => &e.room,
            };
            let d = &req.dispatch;
            if !d.agent_name.is_empty() && !names.contains(&d.agent_name) {
                tracing::info!(agent = %d.agent_name, room = %req.room.name, "not dispatching agent job since no worker is available");
                continue;
            }
            let mut started = Vec::new();
            for ns in namespaces {
                let mut job = pb::Job {
                    id: crabkit_rtc::ids::new_id("AJ_"),
                    dispatch_id: d.id.clone(),
                    r#type: req.job_type as i32,
                    room: Some(req.room.clone()),
                    participant: req.participant.clone(),
                    namespace: ns.clone(),
                    metadata: d.metadata.clone(),
                    agent_name: d.agent_name.clone(),
                    deployment: d.deployment.clone(),
                    attributes: d.attributes.clone(),
                    thread_id: d.thread_id.clone(),
                    created_at: unix_nanos(),
                    ..Default::default()
                };
                let topic = agent_topic(&d.agent_name, ns, &d.deployment);
                let mut opts = RequestOpts::claimed(crabkit_psrpc::DEFAULT_TIMEOUT);
                opts.selection = Selection::AFFINITY;
                let body = job.encode_to_vec();
                match bus.request(SERVICE, "JobRequest", &[&topic, type_topic(job.r#type)], &body, &opts).await {
                    Ok(raw) => {
                        let Ok(res) = rpc::JobRequestResponse::decode(raw) else { continue };
                        job.state = res.state;
                        started.push(job);
                    }
                    Err(err) => tracing::info!(namespace = %ns, agent = %d.agent_name, "failed to send job request: {err}"),
                }
            }
            if started.is_empty() {
                continue;
            }
            let (room, dispatch) = (req.room.name.clone(), d.id.clone());
            st.post(origin, move |st| {
                st.shard.engine.borrow_mut().record_agent_jobs(&room, &dispatch, started);
            });
        }
    }

    /// Shard 0: `JobTerminate` wherever the job runs.
    pub async fn terminate(st: Rc<ShardState>, jobs: Vec<(String, TerminateReason)>) {
        let Some(bus) = st.bus.borrow().clone() else { return };
        for (job_id, reason) in jobs {
            let req = rpc::JobTerminateRequest {
                job_id: job_id.clone(),
                reason: match reason {
                    TerminateReason::AgentLeftRoom => rpc::JobTerminateReason::AgentLeftRoom,
                    TerminateReason::Requested => rpc::JobTerminateReason::TerminationRequested,
                } as i32,
            };
            let opts = RequestOpts::claimed(crabkit_psrpc::DEFAULT_TIMEOUT);
            if let Err(e) = bus.request(SERVICE, "JobTerminate", &[&job_id], &req.encode_to_vec(), &opts).await {
                tracing::debug!(job = %job_id, "job terminate: {e}");
            }
        }
    }
}
