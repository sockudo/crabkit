//! `/rtc` signaling: validation, join, the WebSocket session, token refresh.

use std::cell::Cell;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use crabkit_auth::{AccessToken, Verified};
use crabkit_http::{Conn, Request, Response, ws};
use crabkit_proto::{self as pb, Message};
use crabkit_protojson::Style;
use crabkit_rtc::{JoinError, JoinParams, SignalItem};

use crate::ctx::{Handoff, ShardMsg, ShardState};
use crabkit_rt::ShardId;

pub(crate) const REFRESH_INTERVAL: Duration = Duration::from_secs(5 * 60);
const MIN_TOKEN_TTL: Duration = Duration::from_secs(10 * 60);

fn bool_param(req: &Request, name: &str) -> Option<bool> {
    req.query_param(name).map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

/// `ClientInfo` from query parameters (LiveKit `ParseClientInfo`).
pub fn client_info(req: &Request, remote: SocketAddr) -> pb::ClientInfo {
    use pb::client_info::Sdk;
    let q = |n: &str| req.query_param(n).map(|v| v.into_owned()).unwrap_or_default();
    let sdk = match q("sdk").to_ascii_lowercase().as_str() {
        "js" => Sdk::Js,
        "ios" | "swift" => Sdk::Swift,
        "android" => Sdk::Android,
        "flutter" => Sdk::Flutter,
        "go" => Sdk::Go,
        "unity" => Sdk::Unity,
        "reactnative" => Sdk::ReactNative,
        "rust" => Sdk::Rust,
        "python" => Sdk::Python,
        "cpp" => Sdk::Cpp,
        "unityweb" => Sdk::UnityWeb,
        "node" => Sdk::Node,
        "unreal" => Sdk::Unreal,
        "esp32" => Sdk::Esp32,
        "dotnet" => Sdk::Dotnet,
        _ => Sdk::Unknown,
    };
    let address = req
        .header("cf-connecting-ip")
        .map(str::to_owned)
        .or_else(|| req.header("x-forwarded-for").and_then(|v| v.split(',').next()).map(|s| s.trim().to_owned()))
        .or_else(|| req.header("x-real-ip").map(str::to_owned))
        .unwrap_or_else(|| remote.ip().to_string());
    let capabilities = q("capabilities")
        .split(',')
        .filter_map(|c| pb::client_info::Capability::from_str_name(c.trim()).map(|c| c as i32))
        .collect();
    pb::ClientInfo {
        sdk: sdk as i32,
        version: q("version"),
        protocol: q("protocol").parse().unwrap_or(0),
        os: q("os"),
        os_version: q("os_version"),
        device_model: q("device_model"),
        browser: q("browser"),
        browser_version: q("browser_version"),
        address,
        network: q("network"),
        client_protocol: q("client_protocol").parse().unwrap_or(0),
        capabilities,
        ..Default::default()
    }
}

const MAX_JOIN_REQUEST: u64 = 1 << 20;

/// Decode the `join_request` query parameter (single-PC / `/rtc/v1` mode).
fn join_request(req: &Request) -> Result<Option<pb::JoinRequest>, Response> {
    use std::io::Read;
    let Some(raw) = req.query_param("join_request") else { return Ok(None) };
    let bad = |m: &str| Response::text(400, m.to_owned());
    let wrapped = base64::engine::general_purpose::URL_SAFE
        .decode(raw.as_bytes())
        .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(raw.trim_end_matches('=').as_bytes()))
        .map_err(|_| bad("cannot base64 decode wrapped join request"))?;
    let wrapped =
        pb::WrappedJoinRequest::decode(wrapped.as_slice()).map_err(|_| bad("cannot unmarshal wrapped join request"))?;
    let inner = if wrapped.compression == pb::wrapped_join_request::Compression::Gzip as i32 {
        let mut out = Vec::new();
        flate2::read::GzDecoder::new(wrapped.join_request.as_ref())
            .take(MAX_JOIN_REQUEST + 1)
            .read_to_end(&mut out)
            .map_err(|_| bad("cannot read decompressed join request"))?;
        if out.len() as u64 > MAX_JOIN_REQUEST {
            return Err(bad("join request too large"));
        }
        out
    } else {
        if wrapped.join_request.len() as u64 > MAX_JOIN_REQUEST {
            return Err(bad("join request too large"));
        }
        wrapped.join_request.to_vec()
    };
    pb::JoinRequest::decode(inner.as_slice()).map(Some).map_err(|_| bad("cannot unmarshal join request"))
}

/// `ValidateConnectRequest`: grants → join parameters, or an HTTP error.
pub(crate) fn validate(
    st: &ShardState,
    req: &Request,
    v: &Verified,
    remote: SocketAddr,
) -> Result<JoinParams, Response> {
    let mut params = validate_grants(st, req, v, remote)?;
    params.ice_servers = st.svc.ice_servers_for(&v.api_key, &params.grants.identity);
    Ok(params)
}

fn validate_grants(st: &ShardState, req: &Request, v: &Verified, remote: SocketAddr) -> Result<JoinParams, Response> {
    let jr = join_request(req)?;
    if jr.is_none() && req.path.starts_with("/rtc/v1") {
        return Err(Response::text(400, "join_request is required"));
    }
    let Some(video) = v.grants.video.as_ref() else {
        return Err(Response::text(401, "no permissions to access the room"));
    };
    if !video.room_join {
        return Err(Response::text(401, "permissions denied"));
    }
    let identity = &v.grants.identity;
    if identity.is_empty() {
        return Err(Response::text(400, "identity cannot be empty"));
    }
    let room = if video.room.is_empty() {
        req.query_param("room").map(|r| r.into_owned()).unwrap_or_default()
    } else {
        video.room.clone()
    };
    if room.is_empty() {
        return Err(Response::text(400, "no room name"));
    }
    let lim = &st.svc.config.limit;
    let check = |what: &str, len: usize, max: usize| {
        if max > 0 && len > max {
            Err(Response::text(400, format!("{what} length exceeds limits: max length {max}")))
        } else {
            Ok(())
        }
    };
    check("identity", identity.len(), lim.max_participant_identity_length)?;
    check("room name", room.len(), lim.max_room_name_length)?;
    check("name", v.grants.name.len(), lim.max_participant_name_length)?;
    check("metadata", v.grants.metadata.len(), lim.max_metadata_size as usize)?;

    let attributes = match req.query_param("attributes") {
        Some(a) if !a.is_empty() => {
            if !video.can_update_own_metadata() {
                return Err(Response::text(401, "permissions denied: cannot update attributes"));
            }
            base64::engine::general_purpose::URL_SAFE
                .decode(a.as_bytes())
                .ok()
                .and_then(|b| sonic_rs::from_slice::<HashMap<String, String>>(&b).ok())
        }
        _ => None,
    };
    let mut grants = v.grants.clone();
    if req.query_param("publish").is_some_and(|p| !p.is_empty()) {
        if !video.can_publish() {
            return Err(Response::text(401, "permissions denied: cannot publish"));
        }
        let suffix = req.query_param("publish").unwrap().into_owned();
        grants.identity = format!("{}#{}", grants.identity, suffix);
        if let Some(vg) = grants.video.as_mut() {
            vg.can_subscribe = Some(false);
        }
    }
    let can_update_meta = video.can_update_own_metadata();
    let room_config = v.grants.room_config.as_ref().and_then(|raw| {
        let json = sonic_rs::to_vec(raw).ok()?;
        crabkit_protojson::from_slice::<pb::RoomConfiguration>(&json).ok()
    });
    if let Some(jr) = jr {
        if (!jr.metadata.is_empty() || !jr.participant_attributes.is_empty()) && !can_update_meta {
            return Err(Response::text(401, "permissions denied: cannot update metadata"));
        }
        let mut client = jr.client_info.unwrap_or_default();
        let from_query = client_info(req, remote);
        client.address = from_query.address;
        let cs = jr.connection_settings.unwrap_or_default();
        return Ok(JoinParams {
            room,
            grants,
            client,
            auto_subscribe: cs.auto_subscribe,
            auto_subscribe_data_track: cs.auto_subscribe_data_track.unwrap_or(false),
            adaptive_stream: cs.adaptive_stream,
            reconnect: jr.reconnect,
            reconnect_reason: jr.reconnect_reason,
            disable_ice_lite: cs.disable_ice_lite,
            metadata: (!jr.metadata.is_empty()).then_some(jr.metadata),
            attributes: (!jr.participant_attributes.is_empty())
                .then(|| jr.participant_attributes.into_iter().collect()),
            room_config,
            single_pc: true,
            add_track_requests: jr.add_track_requests,
            publisher_offer: jr.publisher_offer,
            ice_servers: Vec::new(),
        });
    }
    Ok(JoinParams {
        room,
        grants,
        client: client_info(req, remote),
        auto_subscribe: bool_param(req, "auto_subscribe").unwrap_or(true),
        auto_subscribe_data_track: bool_param(req, "auto_subscribe_data_track").unwrap_or(false),
        adaptive_stream: bool_param(req, "adaptive_stream").unwrap_or(false),
        reconnect: bool_param(req, "reconnect").unwrap_or(false),
        reconnect_reason: req.query_param("reconnect_reason").and_then(|r| r.parse().ok()).unwrap_or(0),
        disable_ice_lite: bool_param(req, "disable_ice_lite").unwrap_or(false),
        metadata: None,
        attributes,
        room_config,
        single_pc: false,
        add_track_requests: Vec::new(),
        publisher_offer: None,
        ice_servers: Vec::new(),
    })
}

/// Whether joining requires the room to exist (auto_create off, no roomCreate).
async fn check_room_exists(st: &Rc<ShardState>, params: &JoinParams) -> Result<(), Response> {
    if st.svc.config.room.auto_create || params.grants.video().room_create {
        return Ok(());
    }
    let room = params.room.clone();
    let exists = st.exec(st.shard_for(&room), move |e, _| e.room_exists(&room)).await.unwrap_or(false);
    if exists { Ok(()) } else { Err(Response::text(404, "requested room does not exist")) }
}

/// `/rtc/validate`.
pub async fn validate_endpoint(st: &Rc<ShardState>, req: &Request, remote: SocketAddr) -> Response {
    let v = match crate::auth::authenticate(&st.svc, req) {
        Ok(Some(v)) => v,
        Ok(None) => return Response::text(401, "no permissions to access the room"),
        Err(r) => return r,
    };
    let params = match validate(st, req, &v, remote) {
        Ok(p) => p,
        Err(r) => return r,
    };
    if let Err(r) = check_room_exists(st, &params).await {
        return r;
    }
    Response::text(200, "success")
}

/// `/rtc` WebSocket request on the accepting shard.
pub async fn handle(st: Rc<ShardState>, conn: Conn, req: Request, remote: SocketAddr) {
    let fail = |status: u16, msg: &str| Response::text(status, msg.to_owned());
    if !req.is_websocket_upgrade() {
        conn.respond(fail(404, ""));
        return;
    }
    let v = match crate::auth::authenticate(&st.svc, &req) {
        Ok(Some(v)) => v,
        Ok(None) => {
            conn.respond(fail(401, "no permissions to access the room"));
            return;
        }
        Err(r) => {
            conn.respond(r);
            return;
        }
    };
    let (room, may_create) = match validate(&st, &req, &v, remote) {
        Ok(p) => {
            let create = st.svc.config.room.auto_create || p.grants.video().room_create;
            (p.room, create)
        }
        Err(r) => {
            conn.respond(r);
            return;
        }
    };
    // cluster: the room may live on another node
    if st.redis.is_some() && !crate::cluster::is_forwarded(&req) {
        match st.route_room(&room, may_create).await {
            crate::cluster::Route::Local => {}
            crate::cluster::Route::Remote(owner) => {
                crate::cluster::proxy_ws(conn, &req, owner).await;
                return;
            }
            crate::cluster::Route::Peer(node) => {
                // a livekit-server node: relay over psrpc from core 0
                if st.id.index() == 0 {
                    crate::relay::relay_ws(st, conn, req, v, remote, node).await;
                    return;
                }
                let h = Handoff { conn, req, verified: v, remote };
                if st.mesh.send(ShardId(0), ShardMsg::SignalRelay(Box::new(h), node)).is_err() {
                    tracing::warn!("core 0 unavailable for signal relay");
                }
                return;
            }
            crate::cluster::Route::NotFound => {
                conn.respond(fail(404, "requested room does not exist"));
                return;
            }
            crate::cluster::Route::Unavailable => {
                conn.respond(fail(503, "room routing unavailable, retry"));
                return;
            }
        }
    }
    // livekit-server: a room whose node is over its limits takes nobody new
    if st.over_limits() {
        conn.respond(fail(503, "node has exceeded its configured limit"));
        return;
    }
    let target = st.shard_for(&room);
    if target == st.id {
        serve(st, conn, req, v, remote).await;
        return;
    }
    // hand the socket to the room's shard
    let handoff = Handoff { conn, req, verified: v, remote };
    if st.mesh.send(target, ShardMsg::Signal(Box::new(handoff))).is_err() {
        tracing::warn!(%target, "shard unavailable for handoff");
    }
}

/// Entry point on the room's shard for a handed-off socket.
pub async fn serve_handoff(st: Rc<ShardState>, h: Handoff) {
    serve(st, h.conn, h.req, h.verified, h.remote).await;
}

async fn serve(st: Rc<ShardState>, mut conn: Conn, req: Request, v: Verified, remote: SocketAddr) {
    let params = match validate(&st, &req, &v, remote) {
        Ok(p) => p,
        Err(r) => {
            conn.respond(r);
            return;
        }
    };
    if let Err(r) = check_room_exists(&st, &params).await {
        conn.respond(r);
        return;
    }
    let mut params = params;
    start_room_composite(&st, &mut params).await;
    let Some(handshake) = ws::handshake_response(&req) else {
        conn.respond(Response::text(400, "bad websocket handshake"));
        return;
    };
    let room = params.room.clone();
    let identity = params.grants.identity.clone();
    let protocol = params.client.protocol;
    let offer_in_join = params.publisher_offer.is_some();
    let joined = {
        let r = st.shard.engine.borrow_mut().join(params, Instant::now());
        st.pump_events();
        r
    };
    let joined = match joined {
        Ok(j) => j,
        Err(JoinError::StateMismatch(leave)) => {
            // LiveKit answers a resume for an unknown session over the socket
            let Ok((stream, buffered)) = conn.upgrade(handshake).await else { return };
            let (_r, mut w) = ws::into_split(stream, buffered, 1 << 20);
            let msg = pb::SignalResponse { message: Some(pb::signal_response::Message::Leave(leave)) };
            let _ = w.send_binary(msg.encode_to_vec().into()).await;
            let _ = w.close(1000, "").await;
            let _ = protocol;
            return;
        }
        Err(e) => {
            conn.respond(Response::text(e.http_status(), e.to_string()));
            return;
        }
    };
    let Ok((stream, buffered)) = conn.upgrade(handshake).await else {
        st.shard.engine.borrow_mut().signal_closed(joined.pid, &joined.signal, Instant::now());
        return;
    };
    let limit = st.svc.config.limit.signal_message_size_limit.max(64 * 1024);
    let (mut reader, mut writer) = ws::into_split(stream, buffered, limit);
    let json_mode = Rc::new(Cell::new(false));

    // writer: drain the participant's signal queue
    let queue = joined.signal.clone();
    let json = json_mode.clone();
    let writer_task = tokio::task::spawn_local(async move {
        let mut batch = Vec::with_capacity(16);
        let mut hold_answer = offer_in_join;
        while queue.drain_into(&mut batch).await {
            let split = if std::mem::take(&mut hold_answer) { join_then_more(&batch) } else { None };
            for (i, msg) in batch.drain(..).enumerate() {
                if Some(i) == split {
                    tokio::time::sleep(JOIN_OFFER_ANSWER_DELAY).await;
                }
                let Some(frame) = signal_frame(&msg, json.get()) else { continue };
                drop(msg);
                // a client that stopped reading must not pin this task (and
                // its queue) forever
                match tokio::time::timeout(SIGNAL_WRITE_TIMEOUT, writer.send(frame)).await {
                    Ok(Ok(_)) => {}
                    Ok(Err(_)) | Err(_) => return,
                }
            }
        }
        let _ = writer.close(1000, "").await;
    });

    refresh_token(&st, &room, &identity, Some((&v.api_key, v.expires_at)));
    let refresher = {
        let st = st.clone();
        let identity = identity.clone();
        let (queue, pid) = (joined.signal.clone(), joined.pid);
        tokio::task::spawn_local(async move {
            loop {
                tokio::time::sleep(REFRESH_INTERVAL).await;
                if queue.is_closed() {
                    return;
                }
                // the participant's current room (MoveParticipant)
                let Some(room) = st.shard.engine.borrow().participant_room(pid) else { return };
                refresh_token(&st, &room, &identity, Some((&v.api_key, v.expires_at)));
            }
        })
    };

    // reader: also ends when the session does (kick, ping timeout, a
    // duplicate identity taking over), even if the client stays silent
    let closed = {
        let queue = joined.signal.clone();
        async move {
            while !queue.is_closed() {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    };
    let mut closed = std::pin::pin!(closed);
    loop {
        use futures_util::FutureExt;
        let next = reader.next().fuse();
        let mut next = std::pin::pin!(next);
        let msg = futures_util::select_biased! {
            m = next => m,
            _ = (&mut closed).fuse() => None,
        };
        let Some(msg) = msg else { break };
        let req = match msg {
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
        let Some(req) = req else { continue };
        st.shard.engine.borrow_mut().on_signal(joined.pid, req, Instant::now());
        st.pump_events();
        if joined.signal.is_closed() {
            break;
        }
    }
    st.shard.engine.borrow_mut().signal_closed(joined.pid, &joined.signal, Instant::now());
    st.pump_events();
    joined.signal.close();
    let mut writer_task = writer_task;
    if tokio::time::timeout(SIGNAL_WRITE_TIMEOUT, &mut writer_task).await.is_err() {
        writer_task.abort();
    }
    refresher.abort();
}

/// Longest a single signal message may take to write before the client is
/// considered gone.
const SIGNAL_WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long after the JoinResponse the answer to an offer carried in the
/// join request is sent. Clients apply that offer only after handling the
/// JoinResponse (the Go SDK starts its signal reader first), so an answer
/// right behind it can arrive before the offer is in place and be rejected.
pub(crate) const JOIN_OFFER_ANSWER_DELAY: Duration = Duration::from_millis(10);

/// Whether a batch about to be written holds the JoinResponse with more
/// behind it (which then waits [`JOIN_OFFER_ANSWER_DELAY`]).
pub(crate) fn join_then_more(batch: &[SignalItem]) -> Option<usize> {
    let i = batch.iter().position(|m| matches!(m.message, Some(pb::signal_response::Message::Join(_))))?;
    (i + 1 < batch.len()).then_some(i + 1)
}

/// The WebSocket frame for a queued signal message: protobuf in a binary
/// frame or, once the client has spoken JSON, protojson in a text frame. A
/// shared broadcast is encoded once and its bytes reused by every receiver.
/// `None`: the message has no JSON form (it is skipped).
pub(crate) fn signal_frame(item: &SignalItem, json: bool) -> Option<ws::Message> {
    if !json {
        return Some(ws::Message::Binary(item.proto()));
    }
    item.json(|m| {
        let b = crabkit_protojson::to_vec(m, Style::Compact).ok()?;
        // non-UTF-8 output goes out as an empty text frame, as it always has
        Some(if std::str::from_utf8(&b).is_ok() { b } else { Vec::new() })
    })
    .map(ws::Message::Text)
}

/// A room composite egress in the token's room config starts with the room;
/// like livekit-server (which retries the session once the room exists), a
/// failure leaves the join going ahead without the egress.
pub(crate) async fn start_room_composite(st: &Rc<ShardState>, params: &mut JoinParams) {
    let Some(composite) = params.room_config.as_mut().and_then(|rc| rc.egress.as_mut()).and_then(|e| e.room.take())
    else {
        return;
    };
    let rc = params.room_config.as_ref().expect("checked");
    let create = pb::CreateRoomRequest {
        name: params.room.clone(),
        empty_timeout: rc.empty_timeout,
        departure_timeout: rc.departure_timeout,
        max_participants: rc.max_participants,
        metadata: rc.metadata.clone(),
        sync_streams: rc.sync_streams,
        agents: rc.agents.clone(),
        egress: Some(pb::RoomEgress { room: Some(composite), ..rc.egress.clone().unwrap_or_default() }),
        ..Default::default()
    };
    if let Err(e) = crate::psrpc::create_room_with_egress(st, create).await {
        tracing::warn!(room = %params.room, "room composite egress did not start: {e}");
    }
}

/// A token for `grants` signed with the node's first key (MoveParticipant).
pub(crate) fn mint_token(st: &ShardState, grants: crabkit_auth::ClaimGrants) -> Option<String> {
    let (api_key, secret) = st.svc.secrets.iter().next()?;
    Some(AccessToken::new(api_key.clone(), secret.clone()).grants(grants).ttl(MIN_TOKEN_TTL).to_jwt())
}

/// Send a fresh token with the participant's current claims.
pub fn refresh_token(st: &ShardState, room: &str, identity: &str, signer: Option<(&str, i64)>) {
    let engine = st.shard.engine.borrow();
    let Some(grants) = engine.participant_claims(room, identity) else { return };
    let api_key = signer
        .map(|(k, _)| k.to_owned())
        .filter(|k| st.svc.secrets.contains_key(k))
        .or_else(|| st.svc.secrets.keys().next().cloned())
        .unwrap_or_default();
    let Some(secret) = st.svc.secrets.get(&api_key) else { return };
    let original_exp = signer.map(|(_, e)| e);
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs() as i64);
    let remaining = original_exp.map_or(0, |e| (e - now).max(0) as u64);
    let ttl = Duration::from_secs(remaining).max(MIN_TOKEN_TTL);
    let token = AccessToken::new(api_key, secret.clone()).grants(grants).ttl(ttl).to_jwt();
    engine.send_refresh_token(room, identity, token);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crabkit_rtc::SharedSignal;
    use pb::signal_response::Message as Resp;

    fn broadcasts() -> Vec<Resp> {
        let info = |i: usize| pb::ParticipantInfo {
            sid: format!("PA_{i}"),
            identity: format!("user-{i}"),
            name: format!("Üser \"{i}\""),
            metadata: "{\"k\":\"v\"}".into(),
            attributes: [("a".to_owned(), "b".to_owned())].into(),
            state: pb::participant_info::State::Active as i32,
            joined_at_ms: 1_700_000_000_000 + i as i64,
            version: 3,
            is_publisher: i.is_multiple_of(2),
            tracks: vec![pb::TrackInfo { sid: format!("TR_{i}"), muted: true, width: 640, ..Default::default() }],
            ..Default::default()
        };
        vec![
            Resp::Update(pb::ParticipantUpdate { participants: (0..20).map(info).collect() }),
            Resp::RoomUpdate(pb::RoomUpdate {
                room: Some(pb::Room {
                    sid: "RM_x".into(),
                    name: "r".into(),
                    num_participants: 20,
                    ..Default::default()
                }),
            }),
            Resp::SpeakersChanged(pb::SpeakersChanged {
                speakers: vec![pb::SpeakerInfo { sid: "PA_1".into(), level: 0.5, active: true }],
            }),
        ]
    }

    fn payload(m: ws::Message) -> (bool, bytes::Bytes) {
        match m {
            ws::Message::Binary(b) => (false, b),
            ws::Message::Text(b) => (true, b),
            _ => panic!("data frame expected"),
        }
    }

    /// The frames of a shared broadcast are exactly what each receiver got
    /// when it encoded its own copy, in both protobuf and JSON sessions.
    #[test]
    fn shared_frames_match_per_receiver_encoding() {
        for m in broadcasts() {
            let msg = pb::SignalResponse { message: Some(m.clone()) };
            let shared = SharedSignal::new(m);
            let receivers: Vec<SignalItem> = (0..3).map(|_| SignalItem::Shared(shared.clone())).collect();
            let owned = SignalItem::Owned(msg.clone());

            let want_bin = msg.encode_to_vec();
            let want_text = String::from_utf8(crabkit_protojson::to_vec(&msg, Style::Compact).unwrap()).unwrap();
            for item in receivers.iter().chain([&owned]) {
                assert_eq!(payload(signal_frame(item, false).unwrap()), (false, want_bin.clone().into()));
                assert_eq!(payload(signal_frame(item, true).unwrap()), (true, want_text.clone().into()));
            }
            // one encoding per format, reused by every receiver
            for json in [false, true] {
                let ptrs: Vec<_> =
                    receivers.iter().map(|r| payload(signal_frame(r, json).unwrap()).1.as_ptr()).collect();
                assert!(ptrs.windows(2).all(|w| w[0] == w[1]));
            }
        }
    }

    #[test]
    fn join_split_sees_shared_items() {
        let join = SignalItem::Owned(pb::SignalResponse { message: Some(Resp::Join(Default::default())) });
        let update = || SignalItem::Shared(SharedSignal::new(broadcasts().remove(0)));
        assert_eq!(join_then_more(&[join, update()]), Some(1));
        assert_eq!(join_then_more(&[update()]), None);
    }
}
