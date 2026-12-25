//! `Signal.RelaySignal`: signalling between a livekit-server node and a
//! crabkit node (livekit `routing/signal.go`, `service/signal.go`).
//!
//! The signal node (where the WebSocket landed) opens a psrpc stream to the
//! RTC node (where the room lives). Its first message carries
//! `StartSession`; then each side sends batches of signal messages, each
//! batch numbered with how many messages were sent before it (`seq`) so a
//! retried batch is not delivered twice; a batch with `close` ends the
//! session. The signal node answers pings itself and still forwards them.
//!
//! - [`start`]: crabkit as the RTC node (a livekit node relays to us);
//! - [`relay_ws`]: crabkit as the signal node for a room on a livekit node.

use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use crabkit_auth::Verified;
use crabkit_http::{Conn, Request, Response, ws};
use crabkit_proto::{self as pb, Message, rpc};
use crabkit_protojson::Style;
use crabkit_psrpc::{Bus, Code, Error, RequestOpts, Stream};
use crabkit_rtc::{JoinError, JoinParams};
use pb::signal_request::Message as Req;
use pb::signal_response::Message as Resp;

use crate::ctx::ShardState;

const SERVICE: &str = "Signal";
const METHOD: &str = "RelaySignal";

fn unix_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

/// Retry schedule of livekit's `signalMessageSink`.
struct Retry {
    retry_timeout: Duration,
    min: Duration,
    max: Duration,
}

impl Retry {
    fn of(st: &ShardState) -> Self {
        let c = &st.svc.config.signal_relay;
        Self { retry_timeout: c.retry_timeout, min: c.min_retry_interval, max: c.max_retry_interval }
    }

    /// Send one batch until it is acked or `retry_timeout` passes.
    async fn send(&self, stream: &Stream, msg: &[u8]) -> Result<(), Error> {
        let deadline = Instant::now() + self.retry_timeout;
        let mut interval = self.min;
        loop {
            match stream.send(msg, Some(interval)).await {
                Ok(()) => return Ok(()),
                Err(e) if stream.is_closed() || Instant::now() >= deadline => return Err(e),
                Err(_) => interval = (interval * 2).min(self.max),
            }
        }
    }
}

/// Receive side of `signalMessageReader`: drop what was already delivered.
#[derive(Default)]
struct SeqReader {
    seq: u64,
}

impl SeqReader {
    fn read<T>(&mut self, seq: u64, mut msgs: Vec<T>) -> Result<Vec<T>, Error> {
        if self.seq < seq {
            return Err(Error::new(Code::Internal, "signal message dropped"));
        }
        let skip = ((self.seq - seq) as usize).min(msgs.len());
        msgs.drain(..skip);
        self.seq += msgs.len() as u64;
        Ok(msgs)
    }
}

// ================================================================ RTC node

/// Serve `Signal.RelaySignal` on this node's topic (core 0).
pub async fn start(st: &Rc<ShardState>, bus: &Bus) {
    let node = st.svc.node_id.clone();
    let s = st.clone();
    let handler: crabkit_psrpc::StreamHandler =
        Rc::new(move |stream, _info| Box::pin(serve_session(s.clone(), stream)));
    match bus.register_stream(SERVICE, METHOD, &[&node], false, handler).await {
        Ok(()) => tracing::info!("psrpc: serving Signal.RelaySignal"),
        Err(e) => tracing::error!("psrpc: RelaySignal registration failed: {e}"),
    }
}

/// Inbound traffic for a relayed participant, posted to the room's shard.
enum Up {
    Signal(Box<pb::SignalRequest>),
    /// a relayed ping (answered by the signal node)
    Alive,
}

pub(crate) fn join_params(st: &ShardState, ss: &pb::StartSession) -> Result<JoinParams, Error> {
    let grants: crabkit_auth::ClaimGrants = sonic_rs::from_str(&ss.grants_json)
        .map_err(|e| Error::new(Code::MalformedRequest, format!("failed to read participant from session: {e}")))?;
    let cr = ss
        .create_room
        .clone()
        .unwrap_or_else(|| pb::CreateRoomRequest { name: ss.room_name.clone(), ..Default::default() });
    let room_config = pb::RoomConfiguration {
        name: ss.room_name.clone(),
        empty_timeout: cr.empty_timeout,
        departure_timeout: cr.departure_timeout,
        max_participants: cr.max_participants,
        metadata: cr.metadata,
        egress: cr.egress,
        min_playout_delay: cr.min_playout_delay,
        max_playout_delay: cr.max_playout_delay,
        sync_streams: cr.sync_streams,
        agents: cr.agents,
        tags: cr.tags,
    };
    let ice_servers = st.svc.ice_servers_for(&ss.api_key, &grants.identity);
    Ok(JoinParams {
        room: ss.room_name.clone(),
        grants,
        client: ss.client.clone().unwrap_or_default(),
        auto_subscribe: ss.auto_subscribe,
        auto_subscribe_data_track: ss.auto_subscribe_data_track.unwrap_or(false),
        adaptive_stream: ss.adaptive_stream,
        reconnect: ss.reconnect,
        reconnect_reason: ss.reconnect_reason,
        disable_ice_lite: ss.disable_ice_lite,
        metadata: None,
        attributes: None,
        room_config: Some(room_config),
        single_pc: ss.use_single_peer_connection,
        add_track_requests: ss.add_track_requests.clone(),
        publisher_offer: ss.publisher_offer.clone(),
        ice_servers,
    })
}

/// One relayed participant session (core 0 owns the stream).
async fn serve_session(st: Rc<ShardState>, stream: Stream) -> Result<(), Error> {
    let retry = Retry::of(&st);
    let first = match tokio::time::timeout(retry.retry_timeout, stream.recv()).await {
        Ok(Some(b)) => b,
        Ok(None) => return Ok(()),
        Err(_) => return Err(Error::new(Code::Unknown, "timeout waiting for start session")),
    };
    let req = rpc::RelaySignalRequest::decode(first.as_ref())
        .map_err(|e| Error::new(Code::MalformedRequest, e.to_string()))?;
    let ss = req.start_session.ok_or_else(|| Error::new(Code::Unknown, "expected start session message"))?;
    let mut params = join_params(&st, &ss)?;
    let (room, identity) = (params.room.clone(), params.grants.identity.clone());
    tracing::debug!(%room, %identity, conn = %ss.connection_id, "relayed signal session");
    crate::rtc::start_room_composite(&st, &mut params).await;

    let (up_tx, up_rx) = crossfire::mpsc::unbounded_async::<Up>();
    let (down_tx, down_rx) = crossfire::mpsc::unbounded_async::<Vec<pb::SignalResponse>>();
    let (joined_tx, joined_rx) = crossfire::oneshot::oneshot::<Result<(), String>>();
    let signer = (ss.api_key.clone(), ss.token_expires_at);
    st.post(st.shard_for(&room), move |rs| {
        tokio::task::spawn_local(run_participant(rs.clone(), params, signer, up_rx, down_tx, joined_tx));
    });
    match joined_rx.recv_async().await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            tracing::info!(%room, %identity, "relayed join failed: {e}");
            // livekit closes the sink: the signal node retries, then gives up
            let close = rpc::RelaySignalResponse { responses: Vec::new(), seq: 0, close: true };
            let _ = retry.send(&stream, &close.encode_to_vec()).await;
            return Ok(());
        }
        Err(_) => return Err(Error::new(Code::Unavailable, "shard unavailable")),
    }

    // downlink: participant → signal node
    let down = {
        let stream = stream.clone();
        async move {
            let mut seq = 0u64;
            while let Ok(mut batch) = down_rx.recv().await {
                while let Ok(more) = down_rx.try_recv() {
                    batch.extend(more);
                }
                let n = batch.len() as u64;
                let msg = rpc::RelaySignalResponse { responses: batch, seq, close: false };
                if let Err(e) = retry.send(&stream, &msg.encode_to_vec()).await {
                    tracing::warn!("could not send signal message: {e}");
                }
                seq += n;
                if stream.is_closed() {
                    return;
                }
            }
            let close = rpc::RelaySignalResponse { responses: Vec::new(), seq, close: true };
            let _ = retry.send(&stream, &close.encode_to_vec()).await;
            stream.close(None).await;
        }
    };
    // uplink: signal node → participant
    let up = {
        let stream = stream.clone();
        async move {
            let mut reader = SeqReader::default();
            while let Some(raw) = stream.recv().await {
                let Ok(msg) = rpc::RelaySignalRequest::decode(raw.as_ref()) else { break };
                let close = msg.close;
                match reader.read(msg.seq, msg.requests) {
                    Ok(reqs) => {
                        for r in reqs {
                            let up = match r.message {
                                Some(Req::Ping(_) | Req::PingReq(_)) => Up::Alive,
                                _ => Up::Signal(Box::new(r)),
                            };
                            if up_tx.send(up).is_err() {
                                return;
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!("relay: {e}");
                        break;
                    }
                }
                if close {
                    break;
                }
            }
            // dropping up_tx ends the participant's signal connection
        }
    };
    futures_util::future::join(down, up).await;
    stream.close(None).await;
    Ok(())
}

/// The participant on its room's shard, fed by the relay on core 0.
async fn run_participant(
    st: Rc<ShardState>,
    params: JoinParams,
    signer: (String, i64),
    up: crossfire::AsyncRx<crossfire::mpsc::List<Up>>,
    down: crossfire::MTx<crossfire::mpsc::List<Vec<pb::SignalResponse>>>,
    joined_tx: crossfire::oneshot::TxOneshot<Result<(), String>>,
) {
    let identity = params.grants.identity.clone();
    let offer_in_join = params.publisher_offer.is_some();
    let joined = {
        let r = st.shard.engine.borrow_mut().join(params, Instant::now());
        st.pump_events();
        r
    };
    let joined = match joined {
        Ok(j) => j,
        Err(JoinError::StateMismatch(leave)) => {
            joined_tx.send(Ok(()));
            let _ = down.send(vec![pb::SignalResponse { message: Some(Resp::Leave(leave)) }]);
            return;
        }
        Err(e) => {
            joined_tx.send(Err(e.to_string()));
            return;
        }
    };
    joined_tx.send(Ok(()));
    let queue = joined.signal.clone();
    let writer = tokio::task::spawn_local(async move {
        let mut batch = Vec::with_capacity(16);
        let mut hold_answer = offer_in_join;
        // the relay hands owned messages to another thread: shared broadcasts
        // are copied out here (relayed sessions are rare)
        let owned = |b: &mut Vec<crabkit_rtc::SignalItem>| -> Vec<pb::SignalResponse> {
            b.drain(..).map(crabkit_rtc::SignalItem::into_message).collect()
        };
        while queue.drain_into(&mut batch).await {
            // the JoinResponse alone first (see `JOIN_OFFER_ANSWER_DELAY`)
            if std::mem::take(&mut hold_answer)
                && let Some(split) = crate::rtc::join_then_more(&batch)
            {
                let mut rest = batch.split_off(split);
                if down.send(owned(&mut batch)).is_err() {
                    return;
                }
                tokio::time::sleep(crate::rtc::JOIN_OFFER_ANSWER_DELAY).await;
                std::mem::swap(&mut batch, &mut rest);
            }
            if down.send(owned(&mut batch)).is_err() {
                return;
            }
        }
    });
    let refresher = {
        let st = st.clone();
        let identity = identity.clone();
        let (queue, pid) = (joined.signal.clone(), joined.pid);
        tokio::task::spawn_local(async move {
            loop {
                let Some(room) = st.shard.engine.borrow().participant_room(pid) else { return };
                crate::rtc::refresh_token(&st, &room, &identity, Some((&signer.0, signer.1)));
                tokio::time::sleep(crate::rtc::REFRESH_INTERVAL).await;
                if queue.is_closed() {
                    return;
                }
            }
        })
    };
    while let Ok(msg) = up.recv().await {
        {
            let mut e = st.shard.engine.borrow_mut();
            match msg {
                Up::Signal(r) => e.on_signal(joined.pid, *r, Instant::now()),
                Up::Alive => e.signal_alive(joined.pid, Instant::now()),
            }
        }
        st.pump_events();
        if joined.signal.is_closed() {
            break;
        }
    }
    st.shard.engine.borrow_mut().signal_closed(joined.pid, &joined.signal, Instant::now());
    st.pump_events();
    joined.signal.close();
    let _ = writer.await;
    refresher.abort();
}

// ================================================================ signal node

fn bool_param(req: &Request, name: &str) -> Option<bool> {
    req.query_param(name).map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

/// livekit `ParticipantInit.ToStartSession`.
pub(crate) fn start_session(params: &JoinParams, v: &Verified, req: &Request) -> pb::StartSession {
    let mut create = pb::CreateRoomRequest {
        name: params.room.clone(),
        room_preset: params.grants.room_preset.clone(),
        ..Default::default()
    };
    if let Some(rc) = &params.room_config {
        create.agents = rc.agents.clone();
        create.egress = rc.egress.clone();
        create.empty_timeout = rc.empty_timeout;
        create.departure_timeout = rc.departure_timeout;
        create.max_participants = rc.max_participants;
        create.min_playout_delay = rc.min_playout_delay;
        create.max_playout_delay = rc.max_playout_delay;
        create.sync_streams = rc.sync_streams;
        create.metadata = rc.metadata.clone();
        create.tags = rc.tags.clone();
    }
    let mut grants = params.grants.clone();
    if let Some(m) = &params.metadata {
        grants.metadata = m.clone();
    }
    if let Some(a) = &params.attributes {
        grants.attributes.get_or_insert_with(Default::default).extend(a.iter().map(|(k, v)| (k.clone(), v.clone())));
    }
    pb::StartSession {
        room_name: params.room.clone(),
        identity: grants.identity.clone(),
        name: grants.name.clone(),
        connection_id: crabkit_psrpc::new_id("CO_"),
        reconnect: params.reconnect,
        reconnect_reason: params.reconnect_reason,
        auto_subscribe: params.auto_subscribe,
        auto_subscribe_data_track: req
            .query_param("auto_subscribe_data_track")
            .map(|_| params.auto_subscribe_data_track),
        client: Some(params.client.clone()),
        grants_json: sonic_rs::to_string(&grants).unwrap_or_default(),
        api_key: v.api_key.clone(),
        token_expires_at: v.expires_at,
        adaptive_stream: params.adaptive_stream,
        participant_id: req.query_param("sid").map(|s| s.into_owned()).unwrap_or_default(),
        disable_ice_lite: params.disable_ice_lite,
        create_room: Some(create),
        add_track_requests: params.add_track_requests.clone(),
        publisher_offer: params.publisher_offer.clone(),
        use_single_peer_connection: params.single_pc,
        subscriber_allow_pause: bool_param(req, "subscriber_allow_pause"),
        ..Default::default()
    }
}

/// Open the relay and wait for the RTC node's first response (livekit
/// `startConnection`).
async fn connect(
    st: &Rc<ShardState>,
    bus: &Bus,
    node: &str,
    ss: &pb::StartSession,
    attempt: u32,
) -> Result<(Stream, SeqReader, Vec<pb::SignalResponse>, bool), Error> {
    let mut opts = RequestOpts::claimed(st.svc.config.psrpc.timeout);
    opts.require_claim = false;
    let stream = bus.open_stream(SERVICE, METHOD, &[node], &opts).await?;
    let start = rpc::RelaySignalRequest { start_session: Some(ss.clone()), ..Default::default() };
    if let Err(e) = stream.send(&start.encode_to_vec(), None).await {
        stream.close(Some(e.clone())).await;
        return Err(e);
    }
    let wait = Duration::from_secs(3 + u64::from(attempt));
    let deadline = Instant::now() + wait;
    let mut reader = SeqReader::default();
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let raw = match tokio::time::timeout(left, stream.recv()).await {
            Ok(Some(raw)) => raw,
            Ok(None) => return Err(Error::new(Code::Unknown, "connection closed by media")),
            Err(_) => {
                stream.close(None).await;
                return Err(Error::new(Code::Unknown, "timed out while waiting for signal response"));
            }
        };
        let msg = rpc::RelaySignalResponse::decode(raw.as_ref())
            .map_err(|e| Error::new(Code::MalformedRequest, e.to_string()))?;
        let close = msg.close;
        let res = reader.read(msg.seq, msg.responses)?;
        if !res.is_empty() {
            return Ok((stream, reader, res, close));
        }
        if close {
            stream.close(None).await;
            return Err(Error::new(Code::Unknown, "connection closed by media"));
        }
    }
}

fn http_status(e: &Error) -> u16 {
    match e.code {
        Code::Unknown | Code::Internal | Code::DataLoss => 500,
        Code::InvalidArgument | Code::MalformedRequest | Code::OutOfRange => 400,
        Code::NotFound => 404,
        Code::AlreadyExists | Code::Aborted => 409,
        Code::PermissionDenied => 403,
        Code::ResourceExhausted => 429,
        Code::FailedPrecondition => 412,
        Code::Unimplemented => 501,
        Code::Unavailable => 503,
        Code::DeadlineExceeded => 504,
        Code::Canceled => 408,
        _ => 500,
    }
}

/// A `/rtc` WebSocket for a room on livekit node `node` (core 0).
pub async fn relay_ws(st: Rc<ShardState>, mut conn: Conn, req: Request, v: Verified, remote: SocketAddr, node: String) {
    let params = match crate::rtc::validate(&st, &req, &v, remote) {
        Ok(p) => p,
        Err(r) => {
            conn.respond(r);
            return;
        }
    };
    let Some(bus) = st.bus.borrow().clone() else {
        conn.respond(Response::text(503, "psrpc unavailable"));
        return;
    };
    let Some(handshake) = ws::handshake_response(&req) else {
        conn.respond(Response::text(400, "bad websocket handshake"));
        return;
    };
    let ss = start_session(&params, &v, &req);
    let mut last = Error::new(Code::Unknown, "could not start session");
    let mut opened = None;
    for attempt in 0..st.svc.config.signal_relay.connect_attempts.max(1) {
        match connect(&st, &bus, &node, &ss, attempt).await {
            Ok(c) => {
                opened = Some(c);
                break;
            }
            Err(e) => {
                tracing::debug!(%node, attempt, "relay connect failed: {e}");
                last = e;
            }
        }
    }
    let Some((stream, mut reader, initial, closed)) = opened else {
        conn.respond(Response::text(http_status(&last), last.msg.clone()));
        return;
    };
    let Ok((sock, buffered)) = conn.upgrade(handshake).await else {
        stream.close(None).await;
        return;
    };
    let limit = st.svc.config.limit.signal_message_size_limit.max(64 * 1024);
    let (mut ws_reader, mut ws_writer) = ws::into_split(sock, buffered, limit);
    let json_mode = Rc::new(Cell::new(false));

    // everything for the client goes through one writer
    let (out_tx, out_rx) = crossfire::mpsc::unbounded_async::<pb::SignalResponse>();
    let json = json_mode.clone();
    let writer = tokio::task::spawn_local(async move {
        while let Ok(msg) = out_rx.recv().await {
            let res = if json.get() {
                match crabkit_protojson::to_vec(&msg, Style::Compact) {
                    Ok(b) => ws_writer.send_text(String::from_utf8(b).unwrap_or_default()).await,
                    Err(_) => continue,
                }
            } else {
                ws_writer.send_binary(msg.encode_to_vec().into()).await
            };
            if res.is_err() {
                return;
            }
        }
        let _ = ws_writer.close(1000, "").await;
    });
    for m in initial {
        let _ = out_tx.send(m);
    }

    // RTC node → client
    let down = {
        let stream = stream.clone();
        let out_tx = out_tx.clone();
        async move {
            if closed {
                return;
            }
            while let Some(raw) = stream.recv().await {
                let Ok(msg) = rpc::RelaySignalResponse::decode(raw.as_ref()) else { break };
                let close = msg.close;
                match reader.read(msg.seq, msg.responses) {
                    Ok(res) => {
                        for m in res {
                            if out_tx.send(m).is_err() {
                                return;
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!("relay: {e}");
                        break;
                    }
                }
                if close {
                    break;
                }
            }
        }
    };
    // client → RTC node, batched like livekit's sink
    let (sink_tx, sink_rx) = crossfire::mpsc::unbounded_async::<pb::SignalRequest>();
    let retry = Retry::of(&st);
    let sink = {
        let stream = stream.clone();
        async move {
            let mut seq = 0u64;
            while let Ok(first) = sink_rx.recv().await {
                let mut batch = vec![first];
                while let Ok(more) = sink_rx.try_recv() {
                    batch.push(more);
                }
                let n = batch.len() as u64;
                let msg = rpc::RelaySignalRequest { requests: batch, seq, ..Default::default() };
                if let Err(e) = retry.send(&stream, &msg.encode_to_vec()).await {
                    tracing::warn!("could not send signal message: {e}");
                    stream.close(Some(Error::new(Code::Internal, "signal write failed"))).await;
                    return;
                }
                seq += n;
            }
            let close = rpc::RelaySignalRequest { seq, close: true, ..Default::default() };
            let _ = retry.send(&stream, &close.encode_to_vec()).await;
            stream.close(None).await;
        }
    };
    let up = {
        let stream = stream.clone();
        let out_tx = out_tx.clone();
        async move {
            while let Some(msg) = ws_reader.next().await {
                let r = match msg {
                    Ok(ws::Message::Binary(b)) => {
                        json_mode.set(false);
                        pb::SignalRequest::decode(b.as_ref()).ok()
                    }
                    Ok(ws::Message::Text(t)) => {
                        json_mode.set(true);
                        crabkit_protojson::from_slice::<pb::SignalRequest>(t.as_ref()).ok()
                    }
                    Ok(ws::Message::Close(_)) | Err(_) => break,
                    Ok(_) => continue,
                };
                let Some(r) = r else { continue };
                // pings are answered here and still forwarded (keepalive)
                match &r.message {
                    Some(Req::Ping(_)) => {
                        let _ = out_tx.send(pb::SignalResponse { message: Some(Resp::Pong(unix_ms())) });
                    }
                    Some(Req::PingReq(p)) => {
                        let pong = pb::Pong { last_ping_timestamp: p.timestamp, timestamp: unix_ms() };
                        let _ = out_tx.send(pb::SignalResponse { message: Some(Resp::PongResp(pong)) });
                    }
                    _ => {}
                }
                if stream.is_closed() || sink_tx.send(r).is_err() {
                    break;
                }
            }
            // dropping sink_tx flushes and closes the relay
        }
    };
    let down = async move {
        down.await;
        // the RTC node ended the session: close the client socket
        drop(out_tx);
    };
    let up_done = async move {
        futures_util::future::join(up, sink).await;
    };
    futures_util::pin_mut!(down, up_done);
    match futures_util::future::select(down, up_done).await {
        futures_util::future::Either::Left(((), up)) => {
            // let the client side finish once the socket closes
            let _ = tokio::time::timeout(Duration::from_secs(1), up).await;
        }
        futures_util::future::Either::Right(((), down)) => {
            let _ = tokio::time::timeout(Duration::from_secs(1), down).await;
        }
    }
    stream.close(None).await;
    let _ = writer.await;
}
