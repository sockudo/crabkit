//! `/whip/v1`: LiveKit's native WHIP endpoint (RFC 9725), also what the
//! ingress service proxies WHIP sessions without transcoding to.
//!
//! - `POST /whip/v1` (`application/sdp`, Bearer token with `roomJoin`):
//!   joins a participant, `201` with the answer, `Location`, `ETag` (ICE
//!   ufrag) and ICE servers as `Link` headers.
//! - `PATCH /whip/v1/<participant sid>` (`application/trickle-ice-sdpfrag`,
//!   `If-Match`): trickled candidates.
//! - `DELETE /whip/v1/<participant sid>`: leave.
//!
//! Sessions created by the ingress service (`X-Livekit-Ingress`) report their
//! media every 10 s, and their end, with `IngressHandler.WHIPRTCConnectionNotify`.

use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use crabkit_auth::Verified;
use crabkit_http::{Method, Request, Response};
use crabkit_proto::{Message, rpc};
use crabkit_rtc::JoinParams;
use crabkit_rtc::whip::{WhipError, WhipMedia};

use crate::ctx::ShardState;

pub const PATH: &str = "/whip/v1";
const NOTIFY_INTERVAL: Duration = Duration::from_secs(10);
/// how long a create waits for the tracks it wants to subscribe to
const SUBSCRIBE_WAIT: Duration = Duration::from_secs(60);

fn error(status: u16, msg: &str) -> Response {
    let body = sonic_rs::to_vec(&sonic_rs::json!({ "error": msg })).unwrap_or_default();
    Response::bytes(status, "application/json", body)
}

/// Route a `/whip/v1[/<id>]` request.
pub async fn handle(st: &Rc<ShardState>, req: &Request, remote: SocketAddr) -> Response {
    let id = req.path.strip_prefix(PATH).unwrap_or("").trim_start_matches('/');
    match (req.method, id.is_empty()) {
        (Method::Get, _) => Response::new(204),
        (Method::Options, true) => Response::new(200)
            .header("access-control-allow-origin", "*")
            .header("access-control-allow-headers", "*")
            .header("access-control-allow-methods", "PATCH, OPTIONS, GET, POST, DELETE")
            .header("access-control-expose-headers", "*"),
        (Method::Post, true) => create(st, req, remote).await,
        (Method::Patch, false) => patch(st, req, id).await,
        (Method::Delete, false) => delete(st, req, id).await,
        _ => Response::text(405, "method not allowed"),
    }
}

/// Bearer token with `roomJoin` for a named room and identity.
fn authorize(st: &ShardState, req: &Request) -> Result<(Verified, String), Response> {
    let v = match crate::auth::authenticate(&st.svc, req) {
        Ok(Some(v)) => v,
        Ok(None) => return Err(error(401, "permissions denied")),
        Err(r) => return Err(r),
    };
    let g = v.grants.video();
    if !g.room_join {
        return Err(error(401, "permissions denied"));
    }
    let room = g.room.clone();
    if room.is_empty() {
        return Err(error(401, "room name cannot be empty"));
    }
    Ok((v, room))
}

enum Where {
    Local,
    Done(Response),
    /// a livekit-server node: WHIP over psrpc
    Peer(String),
}

async fn route(st: &Rc<ShardState>, req: &Request, room: &str, create: bool) -> Where {
    if st.redis.is_none() || crate::cluster::is_forwarded(req) {
        return Where::Local;
    }
    match st.route_room(room, create).await {
        crate::cluster::Route::Local => Where::Local,
        crate::cluster::Route::Remote(owner) => Where::Done(crate::cluster::proxy_http(req, owner).await),
        crate::cluster::Route::Peer(node) => Where::Peer(node),
        crate::cluster::Route::NotFound => Where::Done(error(404, "requested room does not exist")),
        crate::cluster::Route::Unavailable => Where::Done(error(503, "room routing unavailable")),
    }
}

/// `WhipError` as the psrpc error livekit-server's WHIP handlers return.
pub(crate) fn whip_psrpc_err(e: WhipError) -> crabkit_psrpc::Error {
    use crabkit_psrpc::{Code, Error};
    let code = match &e {
        WhipError::RoomNotFound | WhipError::NotFound => Code::NotFound,
        WhipError::SessionMismatch { .. } => Code::FailedPrecondition,
        WhipError::BadOffer(_) | WhipError::IceMismatch | WhipError::BadFragment | WhipError::MidMismatch => {
            Code::InvalidArgument
        }
        WhipError::Join(j) => match j.http_status() {
            404 => Code::NotFound,
            400 => Code::InvalidArgument,
            401 | 403 => Code::PermissionDenied,
            503 => Code::Unavailable,
            _ => Code::Internal,
        },
        WhipError::NoBundleMid | WhipError::Restart(_) => Code::InvalidArgument,
        WhipError::NoServer => return Error::no_response(),
    };
    Error::new(code, e.to_string())
}

/// livekit-server's WHIP signal node: the HTTP status of a psrpc error
/// from the RTC node (`client_errors` = InvalidArgument messages that are
/// the client's fault).
fn peer_status(e: &crabkit_psrpc::Error, client_errors: &[WhipError]) -> u16 {
    use crabkit_psrpc::Code;
    match e.code {
        Code::NotFound => 404,
        Code::InvalidArgument if client_errors.iter().any(|c| c.to_string() == e.msg) => 400,
        _ => 500,
    }
}

fn created_response(created: crabkit_rtc::whip::WhipCreated) -> Response {
    let mut resp = Response::new(201)
        .header("content-type", "application/sdp")
        .header("location", format!("{PATH}/{}", created.participant_sid));
    for s in &created.ice_servers {
        for url in &s.urls {
            let mut link = format!("<{url}>; rel=\"ice-server\"");
            if !s.username.is_empty() {
                link.push_str(&format!("; username=\"{}\"", s.username));
            }
            if !s.credential.is_empty() {
                link.push_str(&format!("; credential=\"{}\"", s.credential));
            }
            resp = resp.header("link", link);
        }
    }
    if !created.ice_session_id.is_empty() {
        resp = resp.header("etag", created.ice_session_id.clone());
    }
    resp.body(created.answer.into_bytes())
}

async fn create(st: &Rc<ShardState>, req: &Request, remote: SocketAddr) -> Response {
    let ct = req.header("content-type").unwrap_or("");
    if ct != "application/sdp" {
        return error(400, &format!("unsupported content-type: {ct}"));
    }
    let (v, room) = match authorize(st, req) {
        Ok(x) => x,
        Err(r) => return r,
    };
    if v.grants.identity.is_empty() {
        return error(400, "identity cannot be empty");
    }
    if req.body.is_empty() {
        return error(400, "body does not have SDP offer");
    }
    let Ok(offer) = String::from_utf8(req.body.clone()) else { return error(400, "malformed SDP offer") };
    // LiveKit extension: wait for well-known tracks to subscribe to
    #[derive(serde::Deserialize, Default)]
    #[serde(rename_all = "camelCase", default)]
    struct ClientInfoHeader {
        client_ip: String,
        subscribed_participant_track_names: std::collections::HashMap<String, Vec<String>>,
    }
    let client_header = match req.header("x-livekit-clientinfo").filter(|h| !h.is_empty()) {
        Some(h) => match sonic_rs::from_str::<ClientInfoHeader>(h) {
            Ok(c) => c,
            Err(e) => return error(400, &format!("malformed json in client info header: {e}")),
        },
        None => ClientInfoHeader::default(),
    };
    let may_create = st.svc.config.room.auto_create || v.grants.video().room_create;
    let peer = match route(st, req, &room, may_create).await {
        Where::Local => None,
        Where::Done(r) => return r,
        Where::Peer(node) => Some(node),
    };
    if peer.is_none() && !may_create {
        let r = room.clone();
        if !st.exec(st.shard_for(&room), move |e, _| e.room_exists(&r)).await.unwrap_or(false) {
            return error(404, "requested room does not exist");
        }
    }
    if peer.is_none() && !client_header.subscribed_participant_track_names.is_empty() {
        let deadline = Instant::now() + SUBSCRIBE_WAIT;
        loop {
            let (r, w) = (room.clone(), client_header.subscribed_participant_track_names.clone());
            if st.exec(st.shard_for(&room), move |e, _| e.tracks_published(&r, &w)).await.unwrap_or(false) {
                break;
            }
            if Instant::now() >= deadline {
                return error(503, "could not subscribe to tracks");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    let mut client = crate::rtc::client_info(req, remote);
    if !client_header.client_ip.is_empty() {
        client.address = client_header.client_ip.clone();
    }
    if client.protocol == 0 {
        client.protocol = crabkit_rtc::PROTOCOL_VERSION;
    }
    let room_config = v.grants.room_config.as_ref().and_then(|raw| {
        let json = sonic_rs::to_vec(raw).ok()?;
        crabkit_protojson::from_slice::<crabkit_proto::RoomConfiguration>(&json).ok()
    });
    let identity = v.grants.identity.clone();
    let params = JoinParams {
        room: room.clone(),
        ice_servers: st.svc.ice_servers_for(&v.api_key, &identity),
        grants: v.grants.clone(),
        client,
        auto_subscribe: false,
        auto_subscribe_data_track: false,
        adaptive_stream: false,
        reconnect: false,
        reconnect_reason: 0,
        disable_ice_lite: true,
        metadata: None,
        attributes: None,
        room_config,
        single_pc: true,
        add_track_requests: Vec::new(),
        publisher_offer: None,
    };
    let from_ingress = req.header("x-livekit-ingress").is_some_and(|h| !h.is_empty());
    if let Some(node) = peer {
        // livekit `WHIPService.validateCreate`'s ParticipantInit
        let mut ss = crate::relay::start_session(&params, &v, req);
        ss.auto_subscribe = true;
        ss.use_single_peer_connection = false;
        ss.token_expires_at = 0;
        ss.participant_id.clear();
        ss.subscriber_allow_pause = None;
        let wreq = rpc::WhipCreateRequest {
            start_session: Some(ss),
            offer_sdp: offer,
            subscribed_participant_tracks: client_header
                .subscribed_participant_track_names
                .into_iter()
                .map(|(k, track_names)| (k, rpc::whip_create_request::TrackList { track_names }))
                .collect(),
            from_ingress,
        };
        return match crate::nodes::call::<_, rpc::WhipCreateResponse>(st, "WHIP", "Create", node, &wreq).await {
            Ok(r) => created_response(crabkit_rtc::whip::WhipCreated {
                participant_sid: r.participant_id,
                answer: r.answer_sdp,
                ice_session_id: r.ice_session_id,
                ice_servers: r.ice_servers,
            }),
            Err(e) => error(503, &e.msg),
        };
    }
    let shard = st.shard_for(&room);
    let created = match st.exec(shard, move |e, now| e.whip_create(params, offer, now)).await {
        Some(Ok(c)) => c,
        Some(Err(WhipError::BadOffer(m))) => return error(400, &m),
        Some(Err(WhipError::Join(e))) => return error(e.http_status(), &e.to_string()),
        Some(Err(e)) => return error(500, &e.to_string()),
        None => return error(503, "shard unavailable"),
    };
    if from_ingress {
        let st = st.clone();
        let (room, sid) = (room.clone(), created.participant_sid.clone());
        tokio::task::spawn_local(notify_ingress(st, room, identity, sid));
    }
    created_response(created)
}

async fn patch(st: &Rc<ShardState>, req: &Request, sid: &str) -> Response {
    let ct = req.header("content-type").unwrap_or("");
    if ct != "application/trickle-ice-sdpfrag" {
        return error(400, &format!("unsupported content-type: {ct}"));
    }
    let Some(if_match) = req.header("if-match").map(str::to_owned) else {
        return error(428, "missing entity tag");
    };
    let (v, room) = match authorize(st, req) {
        Ok(x) => x,
        Err(r) => return r,
    };
    if v.grants.identity.is_empty() {
        return error(401, "participant identity cannot be empty");
    }
    let frag = String::from_utf8_lossy(&req.body).into_owned();
    match route(st, req, &room, false).await {
        Where::Local => {}
        Where::Done(r) => return r,
        Where::Peer(node) => return patch_peer(st, &room, &v.grants.identity, sid, &if_match, frag, &node).await,
    }
    let (identity, sid) = (v.grants.identity.clone(), sid.to_owned());
    let r = room.clone();
    if if_match == "*" {
        let res = st.exec(st.shard_for(&room), move |e, now| e.whip_ice_restart(&r, &identity, &sid, &frag, now)).await;
        return match res {
            Some(Ok((fragment, session))) => {
                let mut resp = Response::new(200).header("content-type", "application/trickle-ice-sdpfrag");
                if !session.is_empty() {
                    resp = resp.header("etag", session);
                }
                resp.body(fragment.into_bytes())
            }
            Some(Err(e)) => error(restart_status(&e), &e.to_string()),
            None => error(503, "shard unavailable"),
        };
    }
    match st.exec(st.shard_for(&room), move |e, now| e.whip_trickle(&r, &identity, &sid, &if_match, &frag, now)).await {
        Some(Ok(())) => Response::new(204).header("content-type", "application/trickle-ice-sdpfrag"),
        Some(Err(e)) => error(e.http_status(), &e.to_string()),
        None => error(503, "shard unavailable"),
    }
}

/// PATCH for a session on a livekit-server node (`WHIPParticipant`).
async fn patch_peer(
    st: &Rc<ShardState>,
    room: &str,
    identity: &str,
    sid: &str,
    if_match: &str,
    frag: String,
    node: &str,
) -> Response {
    let topic = crate::nodes::participant_topic_on(st, room, identity, node);
    if if_match == "*" {
        let r = rpc::WhipParticipantIceRestartRequest {
            room: room.to_owned(),
            participant_identity: identity.to_owned(),
            participant_id: sid.to_owned(),
            sdp_fragment: frag,
        };
        return match crate::nodes::call::<_, rpc::WhipParticipantIceRestartResponse>(st, "WHIPParticipant", "ICERestart", topic, &r).await {
            Ok(res) => {
                let mut resp = Response::new(200).header("content-type", "application/trickle-ice-sdpfrag");
                if !res.ice_session_id.is_empty() {
                    resp = resp.header("etag", res.ice_session_id);
                }
                resp.body(res.sdp_fragment.into_bytes())
            }
            Err(e) => error(peer_status(&e, &[WhipError::BadFragment]), &e.msg),
        };
    }
    let r = rpc::WhipParticipantIceTrickleRequest {
        room: room.to_owned(),
        participant_identity: identity.to_owned(),
        participant_id: sid.to_owned(),
        ice_session_id: if_match.to_owned(),
        sdp_fragment: frag,
    };
    match crate::nodes::call::<_, crate::nodes::Empty>(st, "WHIPParticipant", "ICETrickle", topic, &r).await {
        Ok(_) => Response::new(204).header("content-type", "application/trickle-ice-sdpfrag"),
        Err(e) => error(peer_status(&e, &[WhipError::BadFragment, WhipError::MidMismatch, WhipError::IceMismatch]), &e.msg),
    }
}

/// livekit-server answers a failed restart with 404 or, for an unparseable
/// fragment, 400; anything else is a 500.
fn restart_status(e: &WhipError) -> u16 {
    match e {
        WhipError::RoomNotFound | WhipError::NotFound => 404,
        WhipError::BadFragment => 400,
        _ => 500,
    }
}

async fn delete(st: &Rc<ShardState>, req: &Request, sid: &str) -> Response {
    let (v, room) = match authorize(st, req) {
        Ok(x) => x,
        Err(r) => return r,
    };
    if v.grants.identity.is_empty() {
        return error(401, "participant identity cannot be empty");
    }
    match route(st, req, &room, false).await {
        Where::Local => {}
        Where::Done(r) => return r,
        Where::Peer(node) => {
            let r = rpc::WhipParticipantDeleteSessionRequest {
                room: room.clone(),
                participant_identity: v.grants.identity.clone(),
                participant_id: sid.to_owned(),
                from_sweeper: false,
            };
            let topic = crate::nodes::participant_topic_on(st, &room, &v.grants.identity, &node);
            return match crate::nodes::call::<_, crate::nodes::Empty>(st, "WHIPParticipant", "DeleteSession", topic, &r).await {
                Ok(_) => Response::new(200),
                Err(e) => error(404, &e.msg),
            };
        }
    }
    let (identity, sid) = (v.grants.identity.clone(), sid.to_owned());
    let r = room.clone();
    match st.exec(st.shard_for(&room), move |e, now| e.whip_delete(&r, &identity, &sid, now)).await {
        Some(Ok(())) => Response::new(200),
        Some(Err(e)) => error(404, &e.to_string()),
        None => error(503, "shard unavailable"),
    }
}

/// `IngressHandler.WHIPRTCConnectionNotify` (topic: participant sid) every
/// 10 s while the session lives, then once with `closed`.
pub(crate) async fn notify_ingress(st: Rc<ShardState>, room: String, identity: String, sid: String) {
    let shard = st.shard_for(&room);
    let mut last = WhipMedia::default();
    let mut next = Instant::now();
    loop {
        let (r, i, s) = (room.clone(), identity.clone(), sid.clone());
        let media = st.exec(shard, move |e, _| e.whip_media(&r, &i, &s)).await.flatten();
        let closed = media.is_none();
        if let Some(m) = media {
            last = m;
        }
        // a session its owner ended with DELETE is not reported
        let s2 = sid.clone();
        if closed && st.exec(shard, move |e, _| e.whip_take_deleted(&s2)).await.unwrap_or(false) {
            return;
        }
        if closed || Instant::now() >= next {
            let req = rpc::WhiprtcConnectionNotifyRequest {
                participant_id: sid.clone(),
                closed,
                video: last.video.clone(),
                audio: last.audio.clone(),
            };
            let body = req.encode_to_vec();
            let topic = sid.clone();
            let mut opts = crabkit_psrpc::RequestOpts::claimed(crabkit_psrpc::DEFAULT_TIMEOUT);
            opts.require_claim = false;
            let r = st
                .with_bus(move |_, bus| async move {
                    bus.request("IngressHandler", "WHIPRTCConnectionNotify", &[&topic], &body, &opts).await
                })
                .await;
            if let Err(e) = r {
                tracing::debug!(participant = %sid, "WHIP connection notify failed: {e}");
            }
            next = Instant::now() + NOTIFY_INTERVAL;
        }
        if closed {
            return;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}
