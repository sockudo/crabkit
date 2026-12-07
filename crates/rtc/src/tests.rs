//! Engine-level tests of the hardening limits (no network: one shard, no
//! sockets, tracks injected directly).

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crabkit_auth::{ClaimGrants, VideoGrant};
use crabkit_proto as pb;
use crabkit_sfu::Codec;
use pb::signal_request::Message as Req;
use pb::signal_response::Message as Resp;
use str0m::media::{MediaKind, Mid};

use crate::engine::{Engine, EngineConfig};
use crate::fanout::{DownState, Lane, Relay, RelayPacket, SubId, TrackRef};
use crate::pc::{ChannelKind, RtcSettings};
use crate::session::JoinParams;
use crate::state::{Pid, PublishedTrack, TrackKey};

fn config(limit: crabkit_config::LimitConfig) -> Rc<EngineConfig> {
    let provider = str0m::crypto::from_feature_flags();
    let cert = provider.dtls_provider.generate_certificate().expect("cert");
    Rc::new(EngineConfig {
        node_id: "ND_test".into(),
        region: String::new(),
        server_version: "test".into(),
        room: Default::default(),
        limit,
        audio: Default::default(),
        rtc: RtcSettings {
            cert,
            candidates: Vec::new(),
            tcp_candidates: Vec::new(),
            enabled_codecs: vec!["audio/opus".into(), "video/vp8".into()],
            ice_lite: true,
        },
        ice_servers: Vec::new(),
        enable_data_tracks: false,
        enable_participant_data_blob: false,
        dynacast_pause_delay: Duration::from_secs(5),
        fanout_threshold: 1000,
        participant_store: false,
        allow_pause: false,
    })
}

fn engine() -> Engine {
    engine_with(Default::default())
}

fn engine_with(limit: crabkit_config::LimitConfig) -> Engine {
    Engine::new(config(limit), Vec::new()).expect("engine")
}

fn join(e: &mut Engine, room: &str, identity: &str) -> crate::session::Joined {
    let grants = ClaimGrants {
        identity: identity.into(),
        video: Some(VideoGrant { room_join: true, room: room.into(), ..Default::default() }),
        ..Default::default()
    };
    let params = JoinParams {
        room: room.into(),
        grants,
        client: pb::ClientInfo { protocol: 16, ..Default::default() },
        auto_subscribe: false,
        auto_subscribe_data_track: false,
        adaptive_stream: false,
        reconnect: false,
        reconnect_reason: 0,
        disable_ice_lite: false,
        metadata: None,
        attributes: None,
        room_config: None,
        single_pc: false,
        add_track_requests: Vec::new(),
        publisher_offer: None,
        ice_servers: Vec::new(),
    };
    e.join(params, Instant::now()).expect("join")
}

/// A published track without media (the publisher's m-line is never needed).
fn fake_track(e: &mut Engine, publisher: Pid, kind: MediaKind) -> TrackKey {
    let key = TrackKey(e.next_id());
    let typ = if kind == MediaKind::Video { pb::TrackType::Video } else { pb::TrackType::Audio };
    let sid = crate::ids::new_track_id(typ, pb::TrackSource::Unknown);
    let room = e.parts[&publisher].room.clone();
    let codec = if kind == MediaKind::Video { Codec::Vp8 } else { Codec::Opus };
    let mid = Mid::from("0");
    e.insert_track(PublishedTrack {
        key,
        publisher,
        room,
        info: pb::TrackInfo { sid, r#type: typ as i32, ..Default::default() },
        mid,
        mids: vec![(mid, codec)],
        codecs: vec![codec],
        kind,
        codec,
        pt_codecs: Vec::new(),
        encodings: Vec::new(),
        subscribers: Default::default(),
        fan_shards: Vec::new(),
        sub_states: Default::default(),
        layer_counts: Vec::new(),
        ssrc_keys: Vec::new(),
        remote_subs: Vec::new(),
        link_subs: Vec::new(),
        proxy: None,
        audio_level: None,
        muted: false,
        first_subscriber_notified: true,
        dynacast_sent: Vec::new(),
        dynacast_downgrade_at: None,
    });
    let p = e.parts.get_mut(&publisher).unwrap();
    p.published.push(key);
    p.is_publisher = true;
    key
}

/// Participant updates `q` received, as (identity, state) pairs.
fn updates(q: &crate::SignalQueue) -> Vec<(String, i32)> {
    q.take_all()
        .into_iter()
        .filter_map(|m| match m.into_message().message {
            Some(Resp::Update(u)) => Some(u.participants),
            _ => None,
        })
        .flatten()
        .map(|i| (i.identity, i.state))
        .collect()
}

// ------------------------------------------------------------ relay lanes

#[test]
fn relay_lanes() {
    let track = TrackRef { home: 0, key: TrackKey(1) };
    let sub = SubId { home: 0, pid: Pid(1) };
    let pkt = Arc::new(RelayPacket {
        seq: 1,
        ts: 0,
        marker: false,
        layer: 0,
        codec: Codec::Opus,
        keyframe: false,
        payload: Arc::from(&[1u8][..]),
        audio_level: None,
        voice_activity: None,
        video_orientation: None,
    });
    assert_eq!(Relay::Packet { track, pkt: pkt.clone() }.lane(), Lane::Media);
    assert_eq!(Relay::KeyframeReq { track, layer: 0, codec: None }.lane(), Lane::Media);
    assert_eq!(Relay::Data { sub, kind: ChannelKind::Lossy, payload: Default::default() }.lane(), Lane::Media);
    assert_eq!(Relay::Data { sub, kind: ChannelKind::Reliable, payload: Default::default() }.lane(), Lane::Control);
    assert_eq!(Relay::Close { sub }.lane(), Lane::Control);
    assert_eq!(Relay::SubState { sub, connected: true }.lane(), Lane::Control);
    assert_eq!(Relay::RemoveDown { sub, track }.lane(), Lane::Control);

    // one flush: one batch per (shard, lane), order kept, drops counted
    let mut e = engine();
    let sent: Rc<RefCell<Vec<(u16, Lane, usize)>>> = Default::default();
    let log = sent.clone();
    e.set_mesh(0, Arc::from([std::sync::atomic::AtomicUsize::new(0), std::sync::atomic::AtomicUsize::new(0)]), Box::new(
        move |to, batch, lane| {
            log.borrow_mut().push((to, lane, batch.len()));
            lane == Lane::Control // the media lane is "full"
        },
    ));
    for _ in 0..3 {
        e.outbox.push((1, Relay::Packet { track, pkt: pkt.clone() }));
        e.outbox.push((1, Relay::Close { sub }));
    }
    e.flush_outbox();
    let mut got = sent.borrow().clone();
    got.sort();
    assert_eq!(got, vec![(1, Lane::Control, 3), (1, Lane::Media, 3)]);
    let st = e.stats();
    assert_eq!((st.relay_dropped_batches, st.relay_dropped_msgs), (1, 3));
}

// --------------------------------------------------------------- dynacast

#[test]
fn dynacast_counters_are_incremental() {
    let mut e = engine();
    let a = join(&mut e, "r", "a");
    let key = fake_track(&mut e, a.pid, MediaKind::Video);
    let t = e.tracks.get_mut(&key).unwrap();
    let s = |n: u64| SubId { home: 0, pid: Pid(1000 + n) };
    assert_eq!(t.needed_layers(), vec![(Codec::Vp8, [false; 3])]);
    t.set_sub_state(s(1), DownState { codec: None, desired_max: 0, disabled: false });
    assert_eq!(t.needed_layers(), vec![(Codec::Vp8, [true, false, false])]);
    t.set_sub_state(s(2), DownState { codec: Some(Codec::Vp8), desired_max: 2, disabled: false });
    assert_eq!(t.needed_layers(), vec![(Codec::Vp8, [true; 3])]);
    // unchanged state reports nothing
    assert!(!t.set_sub_state(s(2), DownState { codec: Some(Codec::Vp8), desired_max: 2, disabled: false }));
    // disabling removes its layers
    assert!(t.set_sub_state(s(2), DownState { codec: Some(Codec::Vp8), desired_max: 2, disabled: true }));
    assert_eq!(t.needed_layers(), vec![(Codec::Vp8, [true, false, false])]);
    // a codec the track does not carry is ignored
    t.set_sub_state(s(3), DownState { codec: Some(Codec::H264), desired_max: 2, disabled: false });
    assert_eq!(t.needed_layers(), vec![(Codec::Vp8, [true, false, false])]);
    assert!(t.remove_sub_state(&s(1)));
    assert!(!t.remove_sub_state(&s(1)));
    assert_eq!(t.needed_layers(), vec![(Codec::Vp8, [false; 3])]);
    t.set_sub_state(s(2), DownState { codec: Some(Codec::Vp8), desired_max: 1, disabled: false });
    t.reset_sub_codecs(); // every codec unknown → counted against the primary
    assert_eq!(t.needed_layers(), vec![(Codec::Vp8, [true, true, true])]);
    // matches a from-scratch recount
    let scratch: Vec<_> = t.sub_states.values().filter(|s| !s.disabled).map(|s| s.desired_max.min(2)).collect();
    assert_eq!(scratch.iter().copied().max(), Some(2));
}

// ------------------------------------------------------------- track index

#[test]
fn track_index_follows_publish_and_unpublish() {
    let mut e = engine();
    let a = join(&mut e, "r", "a");
    let _b = join(&mut e, "other", "b");
    let key = fake_track(&mut e, a.pid, MediaKind::Audio);
    let sid = e.tracks[&key].info.sid.clone();
    assert_eq!(e.track_by_sid("r", &sid), Some(key));
    assert_eq!(e.track_by_sid("other", &sid), None, "room checked");
    assert_eq!(e.room_tracks("r", None), vec![key]);
    assert!(e.room_tracks("r", Some(a.pid)).is_empty());
    e.unpublish_track(key, false);
    assert_eq!(e.track_by_sid("r", &sid), None);
    assert!(e.track_sids.is_empty());
}

// ----------------------------------------------------- participant updates

#[test]
fn subscriber_updates_are_batched() {
    let mut e = engine();
    let a = join(&mut e, "r", "a");
    let b = join(&mut e, "r", "b");
    let t0 = Instant::now();
    // b is subscriber-only: a hears about it in the next batch, b at once
    assert!(updates(&a.signal).iter().all(|(id, _)| id != "b"));
    assert!(updates(&b.signal).iter().any(|(id, _)| id == "b"));
    e.tick(t0);
    assert!(updates(&a.signal).iter().any(|(id, _)| id == "b"));
    // within the interval further subscriber changes wait
    let c = join(&mut e, "r", "c");
    e.tick(t0 + Duration::from_millis(100));
    assert!(updates(&a.signal).iter().all(|(id, _)| id != "c"));
    e.tick(t0 + crate::session::SUBSCRIBER_UPDATE_INTERVAL + Duration::from_millis(100));
    assert!(updates(&a.signal).iter().any(|(id, _)| id == "c"));
    let _ = updates(&b.signal);
    // a publisher's changes are immediate
    let _key = fake_track(&mut e, c.pid, MediaKind::Audio);
    e.touch_info(c.pid);
    e.process(Instant::now());
    assert!(updates(&a.signal).iter().any(|(id, _)| id == "c"));
    assert!(updates(&b.signal).iter().any(|(id, _)| id == "c"));
}

#[test]
fn subscriber_leave_is_batched_and_coalesced() {
    let mut e = engine();
    let a = join(&mut e, "r", "a");
    let t0 = Instant::now();
    e.tick(t0);
    let mut others = Vec::new();
    for i in 0..20 {
        others.push(join(&mut e, "r", &format!("p{i}")));
    }
    for o in &others {
        e.close_participant(o.pid, pb::DisconnectReason::ClientInitiated, true);
    }
    let _ = updates(&a.signal);
    e.tick(t0 + crate::session::SUBSCRIBER_UPDATE_INTERVAL + Duration::from_millis(10));
    let msgs = a.signal.take_all();
    let lists: Vec<_> = msgs
        .into_iter()
        .filter_map(|m| match m.into_message().message {
            Some(Resp::Update(u)) => Some(u.participants),
            _ => None,
        })
        .collect();
    assert_eq!(lists.len(), 1, "one ParticipantUpdate for the whole batch");
    assert_eq!(lists[0].len(), 20, "one entry per identity: latest state only");
    assert!(lists[0].iter().all(|i| i.state == pb::participant_info::State::Disconnected as i32));
}

#[test]
fn place_sub_counts_incrementally() {
    let mut e = engine();
    let a = join(&mut e, "r", "a");
    let _b = join(&mut e, "r", "b");
    assert_eq!(e.rooms["r"].local_subs, 2);
    e.close_participant(a.pid, pb::DisconnectReason::ClientInitiated, true);
    assert_eq!(e.rooms["r"].local_subs, 1);
}

// ------------------------------------------------------------ slow consumer

#[test]
fn slow_signal_consumer_is_closed() {
    let mut e = engine();
    let a = join(&mut e, "r", "a");
    let now = Instant::now();
    for _ in 0..crate::queue::SIGNAL_QUEUE_MAX_ITEMS + 1 {
        e.on_signal(a.pid, pb::SignalRequest { message: Some(Req::Ping(0)) }, now);
    }
    assert!(a.signal.overflowed());
    e.tick(now);
    assert!(!e.parts.contains_key(&a.pid), "closed as a slow consumer");
    assert!(e.ufrag_map.is_empty() && e.pcs.is_empty(), "connections and demux entries gone");
}

// ---------------------------------------------------- track settings

#[test]
fn track_settings_are_coalesced() {
    let mut e = engine();
    let a = join(&mut e, "r", "a");
    let b = join(&mut e, "r", "b");
    let key = fake_track(&mut e, a.pid, MediaKind::Video);
    e.subscribe(b.pid, key);
    let sid = e.tracks[&key].info.sid.clone();
    let tr = TrackRef { home: 0, key };
    let sub = SubId { home: 0, pid: b.pid };
    let desired = |e: &Engine| e.subs[&sub].downtracks[&tr].selector.desired_max();
    let setting = |q: i32| pb::SignalRequest {
        message: Some(Req::TrackSetting(pb::UpdateTrackSettings {
            track_sids: vec![sid.clone(), sid.clone()],
            quality: q,
            ..Default::default()
        })),
    };
    let now = Instant::now();
    e.on_signal(b.pid, setting(pb::VideoQuality::Low as i32), now);
    assert_eq!(desired(&e), 0, "first request applies at once");
    e.on_signal(b.pid, setting(pb::VideoQuality::Medium as i32), now);
    e.on_signal(b.pid, setting(pb::VideoQuality::High as i32), now);
    assert_eq!(desired(&e), 0, "burst is held back");
    assert_eq!(e.parts[&b.pid].settings_pending.len(), 1, "latest per track");
    e.tick(now);
    assert_eq!(desired(&e), 2, "tick applies the latest");
    assert!(e.parts[&b.pid].settings_pending.is_empty());
}

// ----------------------------------------------------- subscription limits

#[test]
fn subscription_limit_holds_back_and_retries() {
    let limit = crabkit_config::LimitConfig { subscription_limit_video: 1, ..Default::default() };
    let mut e = engine_with(limit);
    let a = join(&mut e, "r", "a");
    let b = join(&mut e, "r", "b");
    let v1 = fake_track(&mut e, a.pid, MediaKind::Video);
    let v2 = fake_track(&mut e, a.pid, MediaKind::Video);
    let au = fake_track(&mut e, a.pid, MediaKind::Audio);
    e.subscribe(b.pid, v1);
    e.subscribe(b.pid, v2);
    e.subscribe(b.pid, au);
    assert_eq!(e.parts[&b.pid].subscribed, vec![v1, au]);
    assert_eq!(e.parts[&b.pid].sub_limited, vec![v2]);
    e.unsubscribe(b.pid, v1);
    assert_eq!(e.parts[&b.pid].subscribed, vec![au, v2]);
    assert!(e.parts[&b.pid].sub_limited.is_empty());
}

#[test]
fn wanted_is_bounded() {
    let mut e = engine();
    let a = join(&mut e, "r", "a");
    let sids: Vec<String> = (0..crate::state::MAX_WANTED + 50).map(|i| format!("TR_x{i}")).collect();
    let req = pb::SignalRequest {
        message: Some(Req::Subscription(pb::UpdateSubscription {
            track_sids: sids,
            subscribe: true,
            ..Default::default()
        })),
    };
    e.on_signal(a.pid, req, Instant::now());
    assert_eq!(e.parts[&a.pid].wanted.len(), crate::state::MAX_WANTED);
}

#[test]
fn too_many_tracks_rejected() {
    let mut e = engine();
    let a = join(&mut e, "r", "a");
    for _ in 0..crate::media::MAX_TRACKS_PER_PARTICIPANT {
        fake_track(&mut e, a.pid, MediaKind::Audio);
    }
    let _ = a.signal.take_all();
    e.add_track(a.pid, pb::AddTrackRequest { cid: "c".into(), r#type: pb::TrackType::Audio as i32, ..Default::default() });
    let rejected = a.signal.take_all().into_iter().any(|m| {
        matches!(m.into_message().message, Some(Resp::RequestResponse(r)) if r.reason == pb::request_response::Reason::LimitExceeded as i32)
    });
    assert!(rejected);
    assert!(e.parts[&a.pid].pending_tracks.is_empty());
}

// ------------------------------------------------------------- metadata

#[test]
fn merged_attribute_size() {
    use std::collections::HashMap;
    let cur: HashMap<String, String> = [("a".into(), "1234".into()), ("lk.x".into(), "zzzz".into())].into();
    let upd: HashMap<String, String> = [("a".into(), String::new()), ("b".into(), "12".into())].into();
    assert_eq!(crate::signal::merged_attributes_size(&cur, &upd), 3);
    let upd: HashMap<String, String> = [("c".into(), "1".into())].into();
    assert_eq!(crate::signal::merged_attributes_size(&cur, &upd), 5 + 2);
}

#[test]
fn attributes_limit_checks_merged_total() {
    let limit = crabkit_config::LimitConfig { max_attributes_size: 16, ..Default::default() };
    let mut e = engine_with(limit);
    let a = join(&mut e, "r", "a");
    e.parts.get_mut(&a.pid).unwrap().permission.can_update_metadata = true;
    let upd = |k: &str| pb::SignalRequest {
        message: Some(Req::UpdateMetadata(pb::UpdateParticipantMetadata {
            attributes: [(k.to_owned(), "0123456".to_owned())].into(),
            ..Default::default()
        })),
    };
    e.on_signal(a.pid, upd("k1"), Instant::now()); // 9 bytes
    e.on_signal(a.pid, upd("k2"), Instant::now()); // 18 merged: refused
    assert_eq!(e.parts[&a.pid].attributes.len(), 1);
}

// --------------------------------------------------------- data packets

#[test]
fn data_token_bucket() {
    let t0 = Instant::now();
    let mut b = (crate::data::DATA_BURST_BYTES, t0);
    let burst = crate::data::DATA_BURST_BYTES as usize;
    assert!(crate::data::take_tokens(&mut b, burst, t0));
    assert!(!crate::data::take_tokens(&mut b, 1, t0));
    let half_sec = t0 + Duration::from_millis(500);
    assert!(crate::data::take_tokens(&mut b, (crate::data::DATA_BYTES_PER_SEC / 2.0) as usize - 16, half_sec));
    assert!(!crate::data::take_tokens(&mut b, 1024, half_sec));
}

#[test]
fn nonce_dedupe() {
    let mut r = crate::room::Room::new(Default::default(), Instant::now());
    let t0 = Instant::now();
    let n = bytes::Bytes::from_static(b"n1");
    assert!(crate::data::remember_nonce(&mut r, &n, t0));
    assert!(!crate::data::remember_nonce(&mut r, &n, t0 + Duration::from_secs(1)));
    // forgotten after the window
    assert!(crate::data::remember_nonce(&mut r, &n, t0 + Duration::from_secs(30)));
    assert_eq!(r.user_nonces.len(), r.nonce_set.len());
}

// -------------------------------------------------------- permissions

#[test]
fn permission_index() {
    use crate::features::SubPermIndex;
    let perm = pb::SubscriptionPermission {
        all_participants: false,
        track_permissions: vec![
            pb::TrackPermission { participant_identity: "bob".into(), track_sids: vec!["T1".into()], ..Default::default() },
            pb::TrackPermission { participant_identity: "bob".into(), track_sids: vec!["T2".into()], ..Default::default() },
            pb::TrackPermission { participant_sid: "PA_eve".into(), all_tracks: true, ..Default::default() },
        ],
    };
    let idx = SubPermIndex::new(&perm);
    assert!(idx.allows("PA_x", "bob", "T1") && idx.allows("PA_x", "bob", "T2"));
    assert!(!idx.allows("PA_x", "bob", "T3"));
    assert!(idx.allows("PA_eve", "eve", "anything"));
    assert!(!idx.allows("PA_y", "mallory", "T1"));
    let all = SubPermIndex::new(&pb::SubscriptionPermission { all_participants: true, track_permissions: vec![] });
    assert!(all.allows("", "", "T"));
}

// -------------------------------------------------------- ICE demux

#[test]
fn ufrags_are_bounded_per_connection() {
    let mut e = engine();
    let a = join(&mut e, "r", "a");
    let pc = e.parts[&a.pid].publisher;
    let before = e.ufrag_map.len();
    for i in 0..5 {
        e.add_ufrag(pc, format!("u{i}"));
    }
    assert_eq!(e.pcs[&pc].ufrags, vec!["u3".to_owned(), "u4".to_owned()]);
    assert!(!e.ufrag_map.contains_key("u0") && e.ufrag_map.contains_key("u3") && e.ufrag_map.contains_key("u4"));
    assert_eq!(e.ufrag_map.len(), before + 1, "original ufrag evicted, two recent kept");
    e.close_participant(a.pid, pb::DisconnectReason::ClientInitiated, true);
    assert!(e.ufrag_map.values().all(|p| *p != pc));
}

#[test]
fn simulate_speaker_is_rate_limited() {
    let mut e = engine();
    let a = join(&mut e, "r", "a");
    let now = Instant::now();
    let sim = pb::SignalRequest {
        message: Some(Req::Simulate(pb::SimulateScenario {
            scenario: Some(pb::simulate_scenario::Scenario::SpeakerUpdate(i32::MAX)),
        })),
    };
    for _ in 0..100 {
        e.on_signal(a.pid, sim.clone(), now);
    }
    let speakers =
        a.signal.take_all().into_iter().filter(|m| matches!(m.message, Some(Resp::SpeakersChanged(_)))).count();
    assert_eq!(speakers, 1);
    assert_eq!(e.simulated_speaker_off.len(), 1);
    e.close_participant(a.pid, pb::DisconnectReason::ClientInitiated, true);
    assert!(e.simulated_speaker_off.is_empty());
}

// ------------------------------------------------------------ shared broadcasts

#[test]
fn room_broadcasts_are_shared_by_receivers() {
    use crate::signal_item::SignalItem;
    let mut e = engine();
    let ps: Vec<_> = (0..5).map(|i| join(&mut e, "r", &format!("p{i}"))).collect();
    for p in &ps {
        let _ = p.signal.take_all();
    }
    let infos: Vec<_> = ps.iter().map(|p| e.participant_info(p.pid)).collect();
    e.send_participant_updates("r", infos.clone());
    e.send_room_update("r");
    e.broadcast_speakers("r", vec![pb::SpeakerInfo { sid: "PA_x".into(), level: 0.5, active: true }]);
    let got: Vec<Vec<SignalItem>> = ps.iter().map(|p| p.signal.take_all()).collect();
    for items in &got {
        assert_eq!(items.len(), 3);
        assert!(matches!(&items[0].message, Some(Resp::Update(u)) if u.participants == infos));
        assert!(matches!(items[1].message, Some(Resp::RoomUpdate(_))));
        assert!(matches!(items[2].message, Some(Resp::SpeakersChanged(_))));
    }
    for k in 0..3 {
        let all: Vec<_> = got
            .iter()
            .map(|items| match &items[k] {
                SignalItem::Shared(s) => Rc::as_ptr(s),
                SignalItem::Owned(m) => panic!("owned broadcast {m:?}"),
            })
            .collect();
        assert!(all.windows(2).all(|w| w[0] == w[1]), "one message for every receiver");
    }
}

// ---------------------------------------------------------------- fuzzing
//
// Structured and byte-level fuzzing of the signal path: every SignalRequest
// variant with random content, plus mutated encodings, against a room of live
// participants with published tracks. Release builds abort on panic, so any
// panic here is a remote crash. FUZZ_ITERS raises the iteration count;
// FUZZ_SEED reproduces a run.

fn fuzz_iters(default: usize) -> usize {
    std::env::var("FUZZ_ITERS").ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn fuzz_rng() -> fastrand::Rng {
    let seed = std::env::var("FUZZ_SEED").ok().and_then(|v| v.parse().ok()).unwrap_or_else(|| fastrand::u64(..));
    eprintln!("fuzz seed {seed} (FUZZ_SEED={seed} to reproduce)");
    fastrand::Rng::with_seed(seed)
}

struct Gen<'a> {
    rng: &'a mut fastrand::Rng,
    /// sids and identities that exist, so requests hit real state
    names: Vec<String>,
}

impl Gen<'_> {
    fn s(&mut self) -> String {
        match self.rng.u8(..6) {
            0 => String::new(),
            1 | 2 => self.names[self.rng.usize(..self.names.len())].clone(),
            3 => "x".repeat(self.rng.usize(..5000)),
            4 => (0..self.rng.usize(..40)).map(|_| char::from_u32(self.rng.u32(..0x11_0000)).unwrap_or('?')).collect(),
            _ => format!("TR_{}", self.rng.u32(..)),
        }
    }
    fn n(&mut self) -> i32 {
        match self.rng.u8(..4) {
            0 => 0,
            1 => -1,
            2 => i32::MAX,
            _ => self.rng.i32(-5..5000),
        }
    }
    fn list(&mut self) -> Vec<String> {
        let n = if self.rng.u8(..20) == 0 { self.rng.usize(..3000) } else { self.rng.usize(..4) };
        (0..n).map(|_| self.s()).collect()
    }
    fn sdp(&mut self) -> String {
        let base = "v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\na=group:BUNDLE 0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\nc=IN IP4 0.0.0.0\r\na=mid:0\r\na=ice-ufrag:abcd\r\na=ice-pwd:aaaaaaaaaaaaaaaaaaaaaaaa\r\na=fingerprint:sha-256 00:11\r\na=setup:actpass\r\na=rtpmap:111 opus/48000/2\r\n";
        let mut b = base.as_bytes().to_vec();
        for _ in 0..self.rng.usize(..8) {
            let i = self.rng.usize(..b.len());
            b[i] = self.rng.u8(..);
        }
        String::from_utf8_lossy(&b).into_owned()
    }
    fn request(&mut self) -> pb::SignalRequest {
        let m = match self.rng.u8(..22) {
            0 => Req::Offer(pb::SessionDescription { r#type: "offer".into(), sdp: self.sdp(), ..Default::default() }),
            1 => Req::Answer(pb::SessionDescription { r#type: "answer".into(), sdp: self.sdp(), ..Default::default() }),
            2 => Req::Trickle(pb::TrickleRequest {
                candidate_init: self.s(),
                target: self.n(),
                r#final: self.rng.bool(),
            }),
            3 => Req::AddTrack(pb::AddTrackRequest {
                cid: self.s(),
                name: self.s(),
                r#type: self.n(),
                width: self.rng.u32(..),
                height: self.rng.u32(..),
                muted: self.rng.bool(),
                source: self.n(),
                sid: self.s(),
                ..Default::default()
            }),
            4 => Req::Mute(pb::MuteTrackRequest { sid: self.s(), muted: self.rng.bool() }),
            5 => Req::Subscription(pb::UpdateSubscription {
                track_sids: self.list(),
                subscribe: self.rng.bool(),
                participant_tracks: (0..self.rng.usize(..3))
                    .map(|_| pb::ParticipantTracks { participant_sid: self.s(), track_sids: self.list() })
                    .collect(),
            }),
            6 => Req::TrackSetting(pb::UpdateTrackSettings {
                track_sids: self.list(),
                disabled: self.rng.bool(),
                quality: self.n(),
                width: self.rng.u32(..),
                height: self.rng.u32(..),
                fps: self.rng.u32(..),
                priority: self.rng.u32(..),
                ..Default::default()
            }),
            7 => Req::Leave(pb::LeaveRequest { reason: self.n(), ..Default::default() }),
            8 => Req::UpdateLayers(pb::UpdateVideoLayers { track_sid: self.s(), ..Default::default() }),
            9 => Req::SubscriptionPermission(pb::SubscriptionPermission {
                all_participants: self.rng.bool(),
                track_permissions: (0..self.rng.usize(..5))
                    .map(|_| pb::TrackPermission {
                        participant_sid: self.s(),
                        all_tracks: self.rng.bool(),
                        track_sids: self.list(),
                        participant_identity: self.s(),
                    })
                    .collect(),
            }),
            10 => Req::SyncState(pb::SyncState {
                answer: Some(pb::SessionDescription { r#type: "answer".into(), sdp: self.sdp(), ..Default::default() }),
                subscription: Some(pb::UpdateSubscription { track_sids: self.list(), subscribe: true, ..Default::default() }),
                ..Default::default()
            }),
            11 => {
                use pb::simulate_scenario::Scenario as S;
                let sc = match self.rng.u8(..4) {
                    0 => S::SpeakerUpdate(self.n()),
                    1 => S::SubscriberBandwidth(self.rng.i64(..)),
                    2 => S::DisconnectSignalOnResume(self.rng.bool()),
                    _ => S::LeaveRequestFullReconnect(self.rng.bool()),
                };
                Req::Simulate(pb::SimulateScenario { scenario: Some(sc) })
            }
            12 => Req::Ping(self.rng.i64(..)),
            13 => Req::UpdateMetadata(pb::UpdateParticipantMetadata {
                metadata: self.s(),
                name: self.s(),
                attributes: (0..self.rng.usize(..6)).map(|_| (self.s(), self.s())).collect(),
                request_id: self.rng.u32(..),
            }),
            14 => Req::PingReq(pb::Ping { timestamp: self.rng.i64(..), rtt: self.rng.i64(..) }),
            15 => Req::UpdateAudioTrack(pb::UpdateLocalAudioTrack { track_sid: self.s(), ..Default::default() }),
            16 => Req::UpdateVideoTrack(pb::UpdateLocalVideoTrack {
                track_sid: self.s(),
                width: self.rng.u32(..),
                height: self.rng.u32(..),
            }),
            17 => Req::PublishDataTrackRequest(pb::PublishDataTrackRequest {
                pub_handle: self.rng.u32(..),
                name: self.s(),
                ..Default::default()
            }),
            18 => Req::UnpublishDataTrackRequest(pb::UnpublishDataTrackRequest { pub_handle: self.rng.u32(..) }),
            19 => Req::UpdateDataSubscription(pb::UpdateDataSubscription::default()),
            20 => Req::StoreDataBlobRequest(pb::StoreDataBlobRequest::default()),
            _ => Req::GetDataBlobRequest(pb::GetDataBlobRequest::default()),
        };
        pb::SignalRequest { message: Some(m) }
    }
}

fn mutate(rng: &mut fastrand::Rng, mut b: Vec<u8>) -> Vec<u8> {
    for _ in 0..rng.usize(1..6) {
        match rng.u8(..5) {
            0 if !b.is_empty() => {
                let i = rng.usize(..b.len());
                b[i] ^= 1 << rng.u8(..8);
            }
            1 => {
                let i = rng.usize(..=b.len());
                b.insert(i, rng.u8(..));
            }
            2 if !b.is_empty() => {
                let i = rng.usize(..b.len());
                b.remove(i);
            }
            3 => b.truncate(rng.usize(..=b.len())),
            _ => {
                let i = rng.usize(..=b.len());
                let junk: Vec<u8> = (0..rng.usize(..16)).map(|_| rng.u8(..)).collect();
                b.splice(i..i, junk);
            }
        }
    }
    b
}

#[test]
fn fuzz_signal_requests() {
    use prost::Message;
    let mut rng = fuzz_rng();
    let iters = fuzz_iters(4000);
    let mut e = engine();
    let mut people: Vec<crate::session::Joined> = (0..4).map(|i| join(&mut e, "fuzz", &format!("p{i}"))).collect();
    let tracks: Vec<TrackKey> = people.iter().map(|j| fake_track(&mut e, j.pid, MediaKind::Audio)).collect();
    let mut names: Vec<String> = people.iter().map(|j| j.sid.clone()).collect();
    names.extend((0..4).map(|i| format!("p{i}")));
    names.extend(tracks.iter().filter_map(|k| e.tracks.get(k).map(|t| t.info.sid.clone())));
    let mut now = Instant::now();
    for i in 0..iters {
        let mut g = Gen { rng: &mut rng, names: names.clone() };
        let req = g.request();
        let req = if rng.u8(..3) == 0 {
            // byte-level: mutate the encoding, deliver whatever still decodes
            match pb::SignalRequest::decode(mutate(&mut rng, req.encode_to_vec()).as_slice()) {
                Ok(r) => r,
                Err(_) => continue,
            }
        } else {
            req
        };
        let who = people[rng.usize(..people.len())].pid;
        e.on_signal(who, req, now);
        now += Duration::from_millis(rng.u64(..200));
        e.on_timeout(now);
        e.process(now);
        // keep the room populated: replace anyone who left
        if i % 50 == 0 {
            for j in &mut people {
                if j.signal.is_closed() {
                    *j = join(&mut e, "fuzz", &format!("r{i}_{}", rng.u32(..)));
                }
            }
            for j in &people {
                let _ = j.signal.take_all();
            }
        }
    }
}

#[test]
fn fuzz_wire_parsers() {
    let mut rng = fuzz_rng();
    let iters = fuzz_iters(50_000);
    let stun = {
        // a valid binding request with USERNAME "server:client"
        let mut m = vec![0x00, 0x01, 0x00, 0x14, 0x21, 0x12, 0xa4, 0x42];
        m.extend_from_slice(&[7; 12]);
        m.extend_from_slice(&[0x00, 0x06, 0x00, 0x0d]);
        m.extend_from_slice(b"server:client\0\0\0");
        m
    };
    // a data track packet with an extension block (header bit 0x04)
    let mut dt = vec![0x04; 12];
    dt.extend_from_slice(&[0x00, 0x01, 0x01, 0x02, 0xaa, 0xbb]);
    dt.extend_from_slice(b"payload");
    for _ in 0..iters {
        let len = rng.usize(..1600);
        let random: Vec<u8> = (0..len).map(|_| rng.u8(..)).collect();
        for buf in [random, mutate(&mut rng, stun.clone()), mutate(&mut rng, dt.clone())] {
            let _ = crate::udp::stun_server_ufrag(&buf);
            let _ = crate::datatrack::valid_packet(&buf);
            for codec in [Codec::Vp8, Codec::Vp9, Codec::H264, Codec::H265, Codec::Av1, Codec::Opus, Codec::Red, Codec::Rtx] {
                let _ = codec.is_keyframe(&buf);
            }
            let _ = crabkit_sfu::codec::vp8_temporal_layer(&buf);
        }
    }
}

// ------------------------------------------------------------ split-brain eviction

#[test]
fn evicted_room_tells_participants_to_reconnect() {
    let Ok(mut cfg) = Rc::try_unwrap(config(Default::default())) else { unreachable!() };
    cfg.participant_store = true;
    let mut e = Engine::new(Rc::new(cfg), Vec::new()).expect("engine");
    let a = join(&mut e, "r", "a");
    let b = join(&mut e, "r", "b");
    let _ = (a.signal.take_all(), b.signal.take_all());
    e.events.clear();
    assert!(e.evict_room("r", Instant::now()));
    assert!(!e.room_exists("r"));
    for q in [&a.signal, &b.signal] {
        let leave = q
            .take_all()
            .into_iter()
            .find_map(|m| match m.into_message().message {
                Some(Resp::Leave(l)) => Some(l),
                _ => None,
            })
            .expect("leave");
        assert_eq!(leave.action, pb::leave_request::Action::Reconnect as i32);
        assert_eq!(leave.reason, pb::DisconnectReason::StateMismatch as i32);
        assert!(leave.can_reconnect);
    }
    let evs = std::mem::take(&mut e.events);
    assert!(evs.iter().any(|ev| matches!(ev, crate::ServiceEvent::RoomEvicted(n) if n == "r")));
    assert!(!evs.iter().any(|ev| matches!(ev, crate::ServiceEvent::RoomClosed(_))));
    // the owner's participant entries stay in the store
    let gone: Vec<_> = evs.iter().filter_map(|ev| match ev {
        crate::ServiceEvent::ParticipantGone { store, .. } => Some(*store),
        _ => None,
    }).collect();
    assert_eq!(gone, [false, false]);
    // no room_finished: the room lives on at its owner
    assert!(!evs.iter().any(|ev| matches!(ev, crate::ServiceEvent::Webhook(w) if w.event == "room_finished")));
    assert!(!e.evict_room("r", Instant::now()));
}

// ------------------------------------------------------------ RED audio

/// An engine whose connections negotiate Opus with RED, as the default config does.
fn red_engine() -> Engine {
    let Ok(mut cfg) = Rc::try_unwrap(config(Default::default())) else {
        unreachable!()
    };
    cfg.rtc.enabled_codecs = vec!["audio/opus".into(), "audio/red".into(), "video/vp8".into()];
    Engine::new(Rc::new(cfg), Vec::new()).expect("engine")
}

/// A libwebrtc publisher offer for one microphone track (`cid` "mic") with
/// Opus (111) and RED over Opus (63).
const RED_OFFER: &str = "v=0\r\n\
o=- 4611731400430051336 2 IN IP4 127.0.0.1\r\n\
s=-\r\n\
t=0 0\r\n\
a=group:BUNDLE 0\r\n\
a=msid-semantic: WMS stream\r\n\
m=audio 9 UDP/TLS/RTP/SAVPF 111 63\r\n\
c=IN IP4 0.0.0.0\r\n\
a=rtcp:9 IN IP4 0.0.0.0\r\n\
a=ice-ufrag:abcd\r\n\
a=ice-pwd:aaaaaaaaaaaaaaaaaaaaaaaa\r\n\
a=ice-options:trickle\r\n\
a=fingerprint:sha-256 00:11:22:33:44:55:66:77:88:99:AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99:AA:BB:CC:DD:EE:FF\r\n\
a=setup:actpass\r\n\
a=mid:0\r\n\
a=extmap:1 urn:ietf:params:rtp-hdrext:ssrc-audio-level\r\n\
a=sendonly\r\n\
a=msid:stream mic\r\n\
a=rtcp-mux\r\n\
a=rtpmap:111 opus/48000/2\r\n\
a=fmtp:111 minptime=10;useinbandfec=1\r\n\
a=rtpmap:63 red/48000/2\r\n\
a=fmtp:63 111/111\r\n\
a=ssrc:1111 cname:pub\r\n\
a=ssrc:1111 msid:stream mic\r\n";

/// Publish "mic" (with `disable_red`) and offer [`RED_OFFER`]: the answer's
/// audio payload types, in order, and the published track.
fn publish_red_offer(disable_red: bool) -> (Engine, Vec<String>, TrackKey) {
    let mut e = red_engine();
    let j = join(&mut e, "red", "pub");
    let now = Instant::now();
    let add = pb::AddTrackRequest {
        cid: "mic".into(),
        name: "mic".into(),
        r#type: pb::TrackType::Audio as i32,
        source: pb::TrackSource::Microphone as i32,
        disable_red,
        ..Default::default()
    };
    e.on_signal(
        j.pid,
        pb::SignalRequest {
            message: Some(Req::AddTrack(add)),
        },
        now,
    );
    let offer = pb::SessionDescription {
        r#type: "offer".into(),
        sdp: RED_OFFER.into(),
        id: 1,
        ..Default::default()
    };
    e.on_signal(
        j.pid,
        pb::SignalRequest {
            message: Some(Req::Offer(offer)),
        },
        now,
    );
    let answer = j
        .signal
        .take_all()
        .into_iter()
        .find_map(|m| match m.into_message().message {
            Some(Resp::Answer(a)) => Some(a.sdp),
            _ => None,
        })
        .expect("answer");
    let pts = answer
        .lines()
        .find_map(|l| l.strip_prefix("m=audio "))
        .expect("audio m-line")
        .split(' ')
        .skip(2) // port, proto
        .map(str::to_owned)
        .collect();
    // str0m raises MediaAdded for the m-line once connected (never, without
    // sockets): raise it as it would
    let pc = e.parts[&j.pid].publisher;
    e.on_media_added(
        pc,
        Mid::from("0"),
        MediaKind::Audio,
        str0m::media::Direction::RecvOnly,
        now,
    );
    let key = *e.parts[&j.pid].published.first().expect("track published");
    (e, pts, key)
}

/// RED rides its own payload type: str0m folds it onto Opus (it never shows in
/// `remote_pts`), so crabkit must still learn that 63 is RED. Otherwise RED
/// packets are taken for Opus and reach subscribers as undecodable "Opus".
#[test]
fn red_payload_type_is_learned_from_the_publisher_offer() {
    let (e, _, key) = publish_red_offer(false);
    let t = &e.tracks[&key];
    assert_eq!(t.codec, Codec::Opus, "the track's codec is the primary");
    assert!(
        t.pt_codecs.contains(&(111, Codec::Opus)),
        "{:?}",
        t.pt_codecs
    );
    assert!(
        t.pt_codecs.contains(&(63, Codec::Red)),
        "RED PT unknown: {:?}",
        t.pt_codecs
    );
}

/// The publisher sends what the answer lists first: RED only for a track that
/// wants it (LiveKit prefers RED for such tracks, and lists Opus first for a
/// track with `disable_red`, which the LiveKit SDKs set for every E2EE track).
#[test]
fn publisher_answer_prefers_red_only_when_the_track_wants_it() {
    let (_, pts, _) = publish_red_offer(false);
    assert_eq!(pts, ["63", "111"], "RED enabled: RED first");
    let (_, pts, _) = publish_red_offer(true);
    assert_eq!(
        pts.first().map(String::as_str),
        Some("111"),
        "disable_red: Opus first, got {pts:?}"
    );
}
