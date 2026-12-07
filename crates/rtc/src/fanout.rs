//! Subscriber sessions and multi-core fan-out.
//!
//! A participant's control state and publisher connection live on the room's
//! *home* shard. Its subscriber connection and every downtrack it receives
//! live in a [`SubSession`], which may be hosted on any shard: small rooms
//! keep it on the home shard (no cross-core traffic at all), large rooms
//! spread subscribers over the least-loaded shards so that encrypting and
//! sending one packet to N subscribers runs on several cores in parallel.
//!
//! Home and host talk exclusively through [`Relay`] messages. When both are
//! the same shard the message is applied synchronously; otherwise it is
//! batched per destination and handed to the cross-shard mesh at the end of
//! the current processing step. Media crosses cores once per packet per
//! shard (an `Arc`), never once per subscriber.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use crabkit_proto as pb;
use crabkit_sfu::Codec;
use crabkit_sfu::munger::RtpMunger;
use crabkit_sfu::selector::{Decision, LayerSelector};
use pb::signal_response::Message as Resp;
use rustc_hash::FxHashMap;
use str0m::media::{Direction, MediaKind, Mid};
use str0m::rtp::{ExtensionValues, RtpWrite, VideoOrientation};
use str0m::Candidate;

use crate::engine::Engine;
use crate::media::{red_pt_of, resolve_codec};
use crate::pc::{ChannelKind, Pc, PcId, PcRole};
use crate::state::{Pid, TrackKey};

/// How long to send blank frames on a silent new downtrack (LiveKit: 5 s).
pub(crate) const KICK_DURATION: Duration = Duration::from_secs(5);
/// Wait before the first blank frame so real media can win.
const KICK_DELAY: Duration = Duration::from_millis(100);
const OPUS_SILENCE: [u8; 3] = [0xf8, 0xff, 0xfe];
/// Single-PC: a downtrack bound while renegotiating a connected PC waits this
/// long before its first packet. Its msid reaches the client in the answer
/// (signalling), its media by UDP; media first makes the client file the
/// track under the m-line's previous msid, for good.
const RENEGOTIATION_HOLD: Duration = Duration::from_millis(50);

/// Globally unique subscriber session: home shard + participant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SubId {
    pub home: u16,
    pub pid: Pid,
}

/// Globally unique published track: home shard + track.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TrackRef {
    pub home: u16,
    pub key: TrackKey,
}

/// One forwarded RTP packet, shared by every shard and subscriber.
#[derive(Debug)]
pub struct RelayPacket {
    pub seq: u64,
    pub ts: u32,
    pub marker: bool,
    pub layer: u8,
    pub codec: Codec,
    pub keyframe: bool,
    /// empty = padding-only (consumes a sequence number, never forwarded)
    pub payload: Arc<[u8]>,
    pub audio_level: Option<i8>,
    pub voice_activity: Option<bool>,
    pub video_orientation: Option<VideoOrientation>,
}

/// What a host needs to know about a track to serve a downtrack.
#[derive(Debug, Clone)]
pub struct DownMeta {
    pub track_sid: String,
    pub publisher_sid: String,
    pub kind: MediaKind,
    /// declared codecs, primary first
    pub codecs: Vec<Codec>,
    /// advertised bitrate per layer (bps, 0 = unknown)
    pub layer_rates: Vec<u64>,
    /// (codec, layer) encodings currently flowing
    pub available: Vec<(Codec, u8)>,
    pub adaptive_stream: bool,
    /// end-to-end encrypted: its payloads are opaque (RED can't be split)
    pub encrypted: bool,
}

/// Cross-shard (or same-shard) messages between home and host.
#[derive(Debug)]
pub enum Relay {
    // ---- home → host
    Open { sub: SubId, server_channels: bool, data_track: bool, ice_lite: bool, protocol: i32 },
    AddDown { sub: SubId, track: TrackRef, meta: Box<DownMeta> },
    RemoveDown { sub: SubId, track: TrackRef },
    Settings { sub: SubId, track: TrackRef, disabled: bool, desired_max: Option<u8> },
    Answer { sub: SubId, sdp: String },
    Trickle { sub: SubId, candidate: String },
    IceRestart { sub: SubId },
    Data { sub: SubId, kind: ChannelKind, payload: Bytes },
    Close { sub: SubId },
    Packet { track: TrackRef, pkt: Arc<RelayPacket> },
    LayerAvail { track: TrackRef, codec: Codec, layer: u8, available: bool },
    /// the publisher's codec list changed (first packet revealed the real codec)
    TrackCodecs { track: TrackRef, codecs: Vec<Codec> },
    // ---- host → home
    Signal { sub: SubId, msg: Box<pb::SignalResponse> },
    KeyframeReq { track: TrackRef, layer: u8, codec: Option<Codec> },
    SubState { sub: SubId, connected: bool },
    SubStats { sub: SubId, loss: f32, rtt_ms: u32 },
    DownState { sub: SubId, track: TrackRef, state: DownState },
    // ---- ForwardParticipant (source home ↔ destination home)
    /// the source's current info and tracks, for its mirror in `room`
    FwdInfo {
        room: String,
        home: u16,
        src: Pid,
        src_room: String,
        info: Box<pb::ParticipantInfo>,
        tracks: Vec<(TrackKey, String)>,
    },
    /// data a destination participant addressed to the mirror, for its source
    FwdDataBack { src: Pid, kind: ChannelKind, payload: Bytes },
    /// the source left
    FwdGone { room: String, identity: String },
    /// the mirror was removed in `room` (on shard `home`)
    FwdStop { src: Pid, home: u16, room: String },
    /// a destination subscriber (hosted on `host`) wants a source track
    FwdSub { sub: SubId, host: u16, identity: String, sid: String, adaptive: bool, track: TrackRef },
    FwdUnsub { sub: SubId, track: TrackRef },
    /// a data packet the source sent, for its mirror's room
    FwdData { room: String, identity: String, dest: Vec<String>, kind: ChannelKind, payload: Bytes },
    /// the source's speaker changes, for its mirror's room
    FwdSpeakers { room: String, speakers: Vec<pb::SpeakerInfo> },
}

/// Which mailbox lane a cross-shard batch travels on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Lane {
    /// reliable, never dropped (session control, signalling, state)
    Control,
    /// best effort, dropped when the destination shard is behind
    Media,
}

impl Relay {
    /// Lane for this message: forwarded media and other traffic whose loss
    /// the protocol already tolerates (keyframe requests are retried, stats
    /// are periodic, lossy data is lossy) is best effort.
    pub fn lane(&self) -> Lane {
        match self {
            Relay::Packet { .. } | Relay::KeyframeReq { .. } | Relay::SubStats { .. } => Lane::Media,
            Relay::Data { kind: ChannelKind::Lossy | ChannelKind::DataTrack, .. } => Lane::Media,
            _ => Lane::Control,
        }
    }
}

/// A downtrack's state as the home shard needs it for dynacast.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DownState {
    pub codec: Option<Codec>,
    pub desired_max: u8,
    pub disabled: bool,
}

/// A subscriber's view of one published track (lives on the host shard).
pub struct DownTrack {
    pub meta: DownMeta,
    /// codec this subscriber receives (resolved from its negotiated m-line)
    pub codec: Option<Codec>,
    pub mid: Option<Mid>,
    pub pt: Option<u8>,
    pub negotiated: bool,
    pub selector: LayerSelector,
    pub munger: RtpMunger,
    pub last_forward: Option<Instant>,
    pub disabled: bool,
    /// paused by the bandwidth allocator (`allow_pause`)
    pub bw_paused: bool,
    pub media_started: bool,
    pub tx_configured: bool,
    pub kick_until: Option<Instant>,
    /// no media before this: bound in an answer the client may not have
    /// applied yet (single-PC renegotiation)
    pub hold_until: Option<Instant>,
}

impl DownTrack {
    fn state(&self) -> DownState {
        DownState { codec: self.codec, desired_max: self.selector.desired_max(), disabled: self.disabled }
    }
}

/// Subscriber connection + downtracks of one participant.
pub struct SubSession {
    pub id: SubId,
    /// connection carrying the downtracks (the publisher PC in single-PC mode)
    pub pc: PcId,
    pub single_pc: bool,
    pub downtracks: FxHashMap<TrackRef, DownTrack>,
    /// single-PC: client recv-only m-lines not yet carrying a downtrack
    pub free_mids: Vec<(Mid, MediaKind)>,
    pub protocol: i32,
    pub connected: bool,
}

impl Engine {
    // ================================================================ routing

    pub(crate) fn sub_id(&self, pid: Pid) -> SubId {
        SubId { home: self.shard, pid }
    }

    pub(crate) fn track_ref(&self, key: TrackKey) -> TrackRef {
        TrackRef { home: self.shard, key }
    }

    /// Deliver a relay message to `shard` (synchronously when local).
    pub(crate) fn relay(&mut self, shard: u16, msg: Relay, now: Instant) {
        if shard == self.shard {
            self.on_relay(msg, now);
        } else {
            self.outbox.push((shard, msg));
        }
    }

    /// Apply one relay message (from this or another shard).
    pub fn on_relay(&mut self, msg: Relay, now: Instant) {
        match msg {
            Relay::Open { sub, server_channels, data_track, ice_lite, protocol } => {
                self.sub_open(sub, server_channels, data_track, ice_lite, protocol, now)
            }
            Relay::AddDown { sub, track, meta } => self.sub_add_down(sub, track, *meta, now),
            Relay::RemoveDown { sub, track } => self.sub_remove_down(sub, track),
            Relay::Settings { sub, track, disabled, desired_max } => {
                self.sub_settings(sub, track, disabled, desired_max, now)
            }
            Relay::Answer { sub, sdp } => self.sub_answer(sub, &sdp, now),
            Relay::Trickle { sub, candidate } => self.sub_trickle(sub, &candidate),
            Relay::IceRestart { sub } => {
                if let Some(pc_id) = self.subs.get(&sub).map(|s| s.pc) {
                    if let Some(pc) = self.pcs.get_mut(&pc_id) {
                        pc.ice_restart_needed = true;
                    }
                    self.want_negotiation(pc_id);
                }
            }
            Relay::Data { sub, kind, payload } => self.sub_data(sub, kind, &payload),
            Relay::Close { sub } => self.sub_close(sub),
            Relay::Packet { track, pkt } => self.fan_out(track, &pkt, now),
            Relay::LayerAvail { track, codec, layer, available } => {
                for s in self.fan.get(&track).cloned().unwrap_or_default() {
                    if let Some(dt) = self.subs.get_mut(&s).and_then(|ss| ss.downtracks.get_mut(&track))
                        && dt.codec.is_none_or(|c| c == codec) {
                            dt.selector.set_available(layer, available);
                        }
                }
            }
            Relay::TrackCodecs { track, codecs } => {
                for s in self.fan.get(&track).cloned().unwrap_or_default() {
                    let Some(ss) = self.subs.get_mut(&s) else { continue };
                    let pc = self.pcs.get(&ss.pc);
                    if let Some(dt) = ss.downtracks.get_mut(&track) {
                        dt.meta.codecs = codecs.clone();
                        dt.codec = None;
                        dt.pt = None;
                        if let (Some(mid), Some(pc)) = (dt.mid, pc)
                            && let Some((c, pt)) = resolve_codec(&pc.rtc, mid, &dt.meta.codecs) {
                                dt.codec = Some(c);
                                dt.pt = Some(pt);
                            }
                    }
                    self.report_down_state(s, track, now);
                }
            }
            Relay::Signal { sub, msg } => {
                if let Some(p) = self.parts.get(&sub.pid) {
                    p.signal.push(crate::SignalItem::Owned(*msg));
                }
            }
            Relay::KeyframeReq { track, layer, codec } => {
                self.request_codec_keyframe(track.key, layer, codec, now)
            }
            Relay::SubState { sub, connected } => self.on_sub_state(sub.pid, connected, now),
            Relay::SubStats { sub, loss, rtt_ms } => self.on_sub_stats(sub.pid, loss, rtt_ms),
            Relay::DownState { sub, track, state } => {
                // only an existing subscription's state (a late report for a
                // removed downtrack must not resurrect it)
                let changed = self
                    .tracks
                    .get_mut(&track.key)
                    .is_some_and(|t| t.sub_states.contains_key(&sub) && t.set_sub_state(sub, state));
                if changed {
                    self.update_dynacast(track.key, now);
                }
            }
            Relay::FwdInfo { room, home, src, src_room, info, tracks } => {
                self.on_fwd_info(room, home, src, *info, tracks, now);
                self.set_mirror_source(&src_room, src, home);
            }
            Relay::FwdDataBack { src, kind, payload } => self.deliver_to_source(src, kind, payload),
            Relay::FwdGone { room, identity } => self.on_fwd_gone(&room, &identity, now),
            Relay::FwdStop { src, home, room } => self.on_fwd_stop(src, home, &room),
            Relay::FwdSub { sub, host, identity, sid, adaptive, track } => {
                self.on_fwd_sub(sub, host, &identity, &sid, adaptive, track.key, now)
            }
            Relay::FwdUnsub { sub, track } => self.on_fwd_unsub(sub, track.key, now),
            Relay::FwdData { room, identity, dest, kind, payload } => {
                if let Some(pid) = self.participant_by_identity(&room, &identity)
                    && self.parts[&pid].forward.is_some()
                {
                    self.route_data(&room, Some(pid), &dest, kind, payload);
                }
            }
            Relay::FwdSpeakers { room, speakers } => self.broadcast_speakers(&room, speakers),
        }
    }

    /// Send a signal response to a subscriber session's participant.
    fn sub_signal(&mut self, sub: SubId, msg: Resp, now: Instant) {
        let msg = pb::SignalResponse { message: Some(msg) };
        self.relay(sub.home, Relay::Signal { sub, msg: Box::new(msg) }, now);
    }

    fn report_down_state(&mut self, sub: SubId, track: TrackRef, now: Instant) {
        let Some(state) = self.subs.get(&sub).and_then(|s| s.downtracks.get(&track)).map(DownTrack::state) else {
            return;
        };
        self.relay(track.home, Relay::DownState { sub, track, state }, now);
    }

    fn want_keyframe(&mut self, track: TrackRef, layer: u8, codec: Option<Codec>, now: Instant) {
        self.relay(track.home, Relay::KeyframeReq { track, layer, codec }, now);
    }

    // ================================================================ hosting

    fn sub_open(&mut self, sub: SubId, server_channels: bool, data_track: bool, ice_lite: bool, protocol: i32, now: Instant) {
        if self.subs.contains_key(&sub) {
            return;
        }
        let mut settings = self.cfg.rtc.clone();
        settings.ice_lite = ice_lite;
        let local = Pid(self.next_id());
        let pc_id = PcId::new(local, PcRole::Subscriber);
        let mut pc = Pc::new(PcRole::Subscriber, &settings, now);
        if server_channels {
            pc.want_server_channels = true;
        }
        pc.data_track = data_track;
        self.add_pc(pc_id, pc);
        if server_channels {
            self.want_negotiation(pc_id);
        }
        self.sub_by_pc.insert(pc_id, sub);
        self.subs.insert(
            sub,
            SubSession {
                id: sub,
                pc: pc_id,
                single_pc: false,
                downtracks: FxHashMap::default(),
                free_mids: Vec::new(),
                protocol,
                connected: false,
            },
        );
    }

    /// Single-PC participants: the session shares the publisher connection
    /// and always lives on the home shard.
    pub(crate) fn sub_open_single_pc(&mut self, sub: SubId, pc: PcId, protocol: i32) {
        self.sub_by_pc.insert(pc, sub);
        self.subs.insert(
            sub,
            SubSession {
                id: sub,
                pc,
                single_pc: true,
                downtracks: FxHashMap::default(),
                free_mids: Vec::new(),
                protocol,
                connected: false,
            },
        );
    }

    fn sub_close(&mut self, sub: SubId) {
        let Some(s) = self.subs.remove(&sub) else { return };
        for track in s.downtracks.keys() {
            if let Some(list) = self.fan.get_mut(track) {
                list.retain(|x| *x != sub);
                if list.is_empty() {
                    self.fan.remove(track);
                }
            }
        }
        self.sub_by_pc.remove(&s.pc);
        if !s.single_pc {
            self.remove_pc(s.pc);
            if let Some(load) = self.load.get(self.shard as usize) {
                load.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }

    fn sub_add_down(&mut self, sub: SubId, track: TrackRef, meta: DownMeta, now: Instant) {
        let Some(s) = self.subs.get_mut(&sub) else { return };
        if s.downtracks.contains_key(&track) {
            return;
        }
        let mut selector = LayerSelector::new();
        if meta.adaptive_stream && meta.kind == MediaKind::Video {
            selector.set_desired_max(0);
        }
        for (_, layer) in &meta.available {
            selector.set_available(*layer, true);
        }
        s.downtracks.insert(
            track,
            DownTrack {
                meta,
                codec: None,
                mid: None,
                pt: None,
                negotiated: false,
                selector,
                munger: RtpMunger::new(),
                last_forward: None,
                disabled: false,
                bw_paused: false,
                media_started: false,
                tx_configured: false,
                kick_until: None,
                hold_until: None,
            },
        );
        let pc = s.pc;
        self.fan.entry(track).or_default().push(sub);
        self.want_negotiation(pc);
        self.report_down_state(sub, track, now);
    }

    fn sub_remove_down(&mut self, sub: SubId, track: TrackRef) {
        if let Some(list) = self.fan.get_mut(&track) {
            list.retain(|x| *x != sub);
            if list.is_empty() {
                self.fan.remove(&track);
            }
        }
        let Some(s) = self.subs.get_mut(&sub) else { return };
        let Some(dt) = s.downtracks.remove(&track) else { return };
        if let Some(mid) = dt.mid {
            if s.single_pc {
                s.free_mids.push((mid, dt.meta.kind));
            } else if let Some(pc) = self.pcs.get_mut(&s.pc) {
                pc.pending_stops.push(mid);
                pc.negotiation_needed = true;
                self.neg_queue.push(s.pc);
            }
        }
    }

    fn sub_settings(&mut self, sub: SubId, track: TrackRef, disabled: bool, desired_max: Option<u8>, now: Instant) {
        let Some(dt) = self.subs.get_mut(&sub).and_then(|s| s.downtracks.get_mut(&track)) else { return };
        if dt.disabled == disabled && desired_max.is_none_or(|l| l.min(2) == dt.selector.desired_max()) {
            return; // nothing changes: no state report, no keyframe
        }
        let was_disabled = dt.disabled;
        dt.disabled = disabled;
        dt.selector.set_paused(disabled || dt.bw_paused);
        if let Some(l) = desired_max {
            dt.selector.set_desired_max(l);
        }
        let target = dt.selector.needs_keyframe();
        let codec = dt.codec;
        self.report_down_state(sub, track, now);
        if was_disabled && !disabled
            && let Some(l) = target {
                self.want_keyframe(track, l, codec, now);
            }
    }

    fn sub_trickle(&mut self, sub: SubId, candidate: &str) {
        let Some(pc) = self.subs.get(&sub).and_then(|s| self.pcs.get_mut(&s.pc)) else { return };
        match Candidate::from_sdp_string(candidate) {
            Ok(c) => pc.rtc.add_remote_candidate(c),
            Err(e) => tracing::debug!(?sub, "unparseable candidate {candidate}: {e}"),
        }
    }

    fn sub_data(&mut self, sub: SubId, kind: ChannelKind, payload: &Bytes) {
        let Some(pc_id) = self.subs.get(&sub).map(|s| s.pc) else { return };
        let Some(pc) = self.pcs.get_mut(&pc_id) else { return };
        pc.send_data(kind, payload);
        self.mark_dirty(pc_id);
    }

    /// Events from a hosted subscriber connection.
    pub(crate) fn on_sub_pc_connected(&mut self, pc_id: PcId, connected: bool, now: Instant) {
        let Some(sub) = self.sub_by_pc.get(&pc_id).copied() else { return };
        let Some(s) = self.subs.get_mut(&sub) else { return };
        if s.single_pc || s.connected == connected {
            return;
        }
        s.connected = connected;
        self.relay(sub.home, Relay::SubState { sub, connected }, now);
    }

    // ========================================================== negotiation

    /// Server offer for a hosted (dual-PC) subscriber connection.
    pub(crate) fn negotiate_sub(&mut self, pc_id: PcId, now: Instant) {
        let Some(sub) = self.sub_by_pc.get(&pc_id).copied() else {
            if let Some(pc) = self.pcs.get_mut(&pc_id) {
                pc.negotiation_needed = false;
            }
            return;
        };
        let (Some(s), Some(pc)) = (self.subs.get_mut(&sub), self.pcs.get_mut(&pc_id)) else { return };
        pc.negotiation_needed = false;
        let mut api = pc.rtc.sdp_api();
        let mut new_ufrag = None;
        if pc.ice_restart_needed {
            pc.ice_restart_needed = false;
            new_ufrag = Some(api.ice_restart(true).ufrag);
        }
        if pc.want_server_channels {
            pc.want_server_channels = false;
            pc.channels.extend(crate::pc::add_server_channels(&mut api, pc.data_track));
        }
        for dt in s.downtracks.values_mut() {
            if dt.mid.is_none() {
                let stream = format!("{}|{}", dt.meta.publisher_sid, dt.meta.track_sid);
                dt.mid = Some(api.add_media(dt.meta.kind, Direction::SendOnly, Some(stream), Some(dt.meta.track_sid.clone()), None));
            }
        }
        for mid in pc.pending_stops.drain(..) {
            api.stop_media(mid);
        }
        if !api.has_changes() {
            return;
        }
        let Some((offer, pending)) = api.apply() else { return };
        pc.offer_id += 1;
        let offer_id = pc.offer_id;
        pc.pending = Some((pending, offer_id));
        pc.negotiation_started = Some(now);
        let mid_to_track_id =
            s.downtracks.values().filter_map(|dt| dt.mid.map(|m| (m.to_string(), dt.meta.track_sid.clone()))).collect();
        let offer = Resp::Offer(pb::SessionDescription {
            r#type: "offer".into(),
            sdp: offer.to_sdp_string(),
            id: offer_id,
            mid_to_track_id,
        });
        if let Some(ufrag) = new_ufrag {
            // keep the previous ufrag routable until the client switches over
            self.add_ufrag(pc_id, ufrag);
        }
        self.sub_signal(sub, offer, now);
        let cands = self.pcs.get(&pc_id).map(|pc| pc.local_candidates_json()).unwrap_or_default();
        let n = cands.len();
        for (i, c) in cands.into_iter().enumerate() {
            let t = Resp::Trickle(pb::TrickleRequest {
                candidate_init: c,
                target: pb::SignalTarget::Subscriber as i32,
                r#final: i + 1 == n,
            });
            self.sub_signal(sub, t, now);
        }
        self.mark_dirty(pc_id);
    }

    fn sub_answer(&mut self, sub: SubId, sdp: &str, now: Instant) {
        let Some(pc_id) = self.subs.get(&sub).map(|s| s.pc) else { return };
        let Some(pc) = self.pcs.get_mut(&pc_id) else { return };
        if let Err(e) = pc.accept_answer(sdp) {
            tracing::warn!(?sub, "subscriber answer: {e}");
            return;
        }
        let Some(s) = self.subs.get_mut(&sub) else { return };
        let pc = &self.pcs[&pc_id];
        let mut need_kf = Vec::new();
        let mut changed = Vec::new();
        for (track, dt) in s.downtracks.iter_mut() {
            let Some(mid) = dt.mid else { continue };
            if dt.negotiated {
                continue;
            }
            if let Some((codec, pt)) = resolve_codec(&pc.rtc, mid, &dt.meta.codecs) {
                dt.codec = Some(codec);
                dt.pt = Some(pt);
            }
            dt.negotiated = true;
            dt.kick_until = Some(now + KICK_DURATION);
            changed.push(*track);
            if dt.meta.kind == MediaKind::Video {
                let layer = dt.selector.needs_keyframe().or(dt.selector.current()).unwrap_or(0);
                need_kf.push((*track, layer, dt.codec));
            }
        }
        for (t, l, c) in need_kf {
            self.want_keyframe(t, l, c, now);
        }
        for t in changed {
            self.report_down_state(sub, t, now);
        }
        // changes that arrived while this offer was outstanding go out now
        if self.pcs.get(&pc_id).is_some_and(|pc| pc.negotiation_needed) {
            self.want_negotiation(pc_id);
        }
        self.mark_dirty(pc_id);
    }

    /// Single-PC: attach pending downtracks to free recv-only m-lines of the
    /// client's latest offer. Returns `(mid, msid stream, msid track)` for every
    /// bound downtrack, for rewriting the answer.
    pub(crate) fn bind_free_mids(&mut self, sub: SubId, slots: Vec<(Mid, MediaKind)>, now: Instant) -> Vec<(String, String, String)> {
        let Some(s) = self.subs.get_mut(&sub) else { return Vec::new() };
        let used: Vec<Mid> = s.downtracks.values().filter_map(|d| d.mid).collect();
        s.free_mids = slots.into_iter().filter(|(m, _)| !used.contains(m)).collect();
        let mut tracks: Vec<TrackRef> = s.downtracks.iter().filter(|(_, d)| d.mid.is_none()).map(|(k, _)| *k).collect();
        tracks.sort();
        let connected = self.pcs.get(&s.pc).is_some_and(|pc| pc.connected);
        let mut need_kf = Vec::new();
        for t in &tracks {
            let dt = s.downtracks.get_mut(t).unwrap();
            if let Some(i) = s.free_mids.iter().position(|(_, k)| *k == dt.meta.kind) {
                let (mid, _) = s.free_mids.remove(i);
                dt.mid = Some(mid);
                dt.negotiated = true;
                dt.kick_until = Some(now + KICK_DURATION);
                dt.pt = None;
                dt.codec = None;
                if connected {
                    // the keyframe is asked for when the hold ends
                    dt.hold_until = Some(now + RENEGOTIATION_HOLD);
                } else if dt.meta.kind == MediaKind::Video {
                    need_kf.push(*t);
                }
            }
        }
        let msids = s
            .downtracks
            .values()
            .filter_map(|d| d.mid.map(|m| (m.to_string(), format!("{}|{}", d.meta.publisher_sid, d.meta.track_sid), d.meta.track_sid.clone())))
            .collect();
        let pending = s.downtracks.values().any(|d| d.mid.is_none());
        let pc_id = s.pc;
        if let Some(pc) = self.pcs.get_mut(&pc_id) {
            pc.requirement_pending = false;
        }
        if pending {
            self.want_negotiation(pc_id);
        }
        for t in need_kf {
            self.want_keyframe(t, 0, None, now);
        }
        for t in tracks {
            self.report_down_state(sub, t, now);
        }
        msids
    }

    /// Single-PC: ask the client to re-offer with enough recv-only m-lines
    /// for every downtrack that has none yet (LiveKit `media_sections_requirement`).
    pub(crate) fn request_media_sections(&mut self, pc_id: PcId, now: Instant) {
        let Some(pc) = self.pcs.get_mut(&pc_id) else { return };
        pc.negotiation_needed = false;
        let Some(sub) = self.sub_by_pc.get(&pc_id).copied() else { return };
        let Some(s) = self.subs.get(&sub) else { return };
        if !s.single_pc || pc.requirement_pending || !s.downtracks.values().any(|d| d.mid.is_none()) {
            return;
        }
        let need = |kind: MediaKind| {
            let want = s.downtracks.values().filter(|d| d.mid.is_none() && d.meta.kind == kind).count();
            let have = s.free_mids.iter().filter(|(_, k)| *k == kind).count();
            want.saturating_sub(have) as u32
        };
        let msg = Resp::MediaSectionsRequirement(pb::MediaSectionsRequirement {
            num_audios: need(MediaKind::Audio),
            num_videos: need(MediaKind::Video),
        });
        pc.requirement_pending = true;
        self.sub_signal(sub, msg, now);
    }

    // ============================================================ forwarding

    /// Forward one packet of `track` to every subscriber hosted on this shard.
    pub(crate) fn fan_out(&mut self, track: TrackRef, pkt: &RelayPacket, now: Instant) {
        let Some(subs) = self.fan.get(&track) else { return };
        if pkt.payload.is_empty() {
            // padding-only (probing): keep outgoing numbering gap-free
            for sub in subs {
                if let Some(dt) = self.subs.get_mut(sub).and_then(|s| s.downtracks.get_mut(&track))
                    && (dt.selector.current() == Some(pkt.layer) || dt.meta.kind == MediaKind::Audio) {
                        dt.munger.drop_packet(pkt.seq);
                    }
            }
            return;
        }
        let is_video = pkt.codec.is_video();
        let ext = ExtensionValues {
            audio_level: pkt.audio_level,
            voice_activity: pkt.voice_activity,
            video_orientation: pkt.video_orientation,
            ..Default::default()
        };
        let mut want_keyframe = false;
        // RED's primary block, split once for every subscriber without RED
        let mut red_primary: Option<Option<Arc<[u8]>>> = None;
        for sub in subs {
            let Some(s) = self.subs.get_mut(sub) else { continue };
            let pc_id = s.pc;
            let Some(dt) = s.downtracks.get_mut(&track) else { continue };
            if !dt.negotiated || dt.disabled {
                continue;
            }
            let Some(mid) = dt.mid else { continue };
            if let Some(hold) = dt.hold_until {
                if now < hold {
                    continue;
                }
                dt.hold_until = None;
                want_keyframe |= is_video;
            }
            let Some(pc) = self.pcs.get_mut(&pc_id) else { continue };
            if dt.codec.is_none() {
                // single-PC downtracks resolve their codec lazily
                if let Some((c, pt)) = resolve_codec(&pc.rtc, mid, &dt.meta.codecs) {
                    dt.codec = Some(c);
                    dt.pt = Some(pt);
                }
            }
            // Opus in RED (RFC 2198) feeds an Opus downtrack: as RED where the
            // subscriber negotiated RED, else as its primary block (LiveKit's
            // RedPrimaryReceiver). Never the RED payload under the Opus type.
            let red_in = pkt.codec == Codec::Red && dt.codec == Some(Codec::Opus);
            if dt.codec != Some(pkt.codec) && !red_in {
                tracing::trace!(?track, want = ?dt.codec, got = ?pkt.codec, "codec mismatch");
                continue;
            }
            let (out_pt, payload) = if !red_in {
                (dt.pt, pkt.payload.clone())
            } else if let Some(red) = dt.pt.and_then(|pt| red_pt_of(&pc.rtc, pt)) {
                (Some(red), pkt.payload.clone())
            } else {
                // an encrypted RED payload is opaque: it can't be split
                let encrypted = dt.meta.encrypted;
                let split = red_primary.get_or_insert_with(|| {
                    (!encrypted)
                        .then(|| crabkit_sfu::red::primary(&pkt.payload))
                        .flatten()
                        .filter(|(_, p)| !p.is_empty())
                        .map(|(_, p)| Arc::from(p))
                });
                let Some(p) = split else {
                    // nothing this subscriber can decode: keep its numbering gap-free
                    tracing::trace!(
                        ?track,
                        seq = pkt.seq,
                        "RED for a subscriber without RED dropped"
                    );
                    dt.munger.drop_packet(pkt.seq);
                    continue;
                };
                (dt.pt, p.clone())
            };
            let decision = if is_video { dt.selector.on_packet(pkt.layer, pkt.keyframe) } else { Decision::Forward };
            if pkt.keyframe || !dt.media_started {
                tracing::trace!(?track, layer = pkt.layer, keyframe = pkt.keyframe, ?decision, target = ?dt.selector.target(), "fan-out decision");
            }
            let advance = |dt: &DownTrack| {
                dt.last_forward.map_or(1, |t| {
                    (now.saturating_duration_since(t).as_micros() as u64 * u64::from(pkt.codec.clock_rate()) / 1_000_000)
                        as u32
                })
            };
            match decision {
                Decision::Drop => {
                    if dt.selector.needs_keyframe().is_some() {
                        want_keyframe = true;
                    }
                    continue;
                }
                Decision::SwitchAndForward => {
                    let a = advance(dt);
                    dt.munger.switch_source(pkt.seq, pkt.ts, a.max(1));
                    dt.media_started = true;
                    dt.kick_until = None;
                }
                Decision::Forward if !dt.media_started => {
                    if is_video && !pkt.keyframe {
                        want_keyframe = true;
                        continue;
                    }
                    let a = advance(dt);
                    dt.munger.switch_source(pkt.seq, pkt.ts, a.max(1));
                    dt.media_started = true;
                    dt.kick_until = None;
                }
                Decision::Forward => {}
            }
            let out = match dt.munger.munge(pkt.seq, pkt.ts) {
                Ok(o) => o,
                Err(e) => {
                    tracing::trace!(?track, seq = pkt.seq, ?e, "munge rejected");
                    continue;
                }
            };
            let Some(pt) = out_pt else {
                tracing::trace!(?track, "no payload type");
                continue;
            };
            dt.last_forward = Some(now);
            let mut api = pc.rtc.direct_api();
            let Some(tx) = api.stream_tx_by_mid(mid, None) else {
                tracing::trace!(?track, %mid, "no send stream");
                continue;
            };
            if !dt.tx_configured {
                // forward as received (LiveKit's "no queue" pacer): BWE still
                // drives layer allocation, but packets are never delayed
                tx.set_unpaced(true);
                dt.tx_configured = true;
            }
            tx.write_rtp(
                RtpWrite::new(pt.into(), out.seq.into(), out.ts, now, payload)
                    .marker(pkt.marker)
                    .ext_vals(ext.clone())
                    .nackable(is_video),
            );
            if self.dirty_set.insert(pc_id) {
                self.dirty.push(pc_id);
            }
        }
        if want_keyframe {
            self.want_keyframe(track, pkt.layer, Some(pkt.codec), now);
        }
    }

    /// Blank frames on silent, freshly negotiated downtracks (call from tick).
    pub(crate) fn kick_downtracks(&mut self, now: Instant) {
        let mut touched = Vec::new();
        for s in self.subs.values_mut() {
            let Some(pc) = self.pcs.get_mut(&s.pc) else { continue };
            if !pc.connected {
                continue;
            }
            for dt in s.downtracks.values_mut() {
                let Some(until) = dt.kick_until else { continue };
                if dt.media_started || now >= until || dt.disabled {
                    dt.kick_until = None;
                    continue;
                }
                if dt.hold_until.is_some_and(|h| now < h) {
                    continue;
                }
                if now + KICK_DURATION < until + KICK_DELAY {
                    continue; // grace period for real media
                }
                let Some(mid) = dt.mid else { continue };
                if dt.codec.is_none()
                    && let Some((c, pt)) = resolve_codec(&pc.rtc, mid, &dt.meta.codecs) {
                        dt.codec = Some(c);
                        dt.pt = Some(pt);
                    }
                let (Some(codec), Some(pt)) = (dt.codec, dt.pt) else { continue };
                let (payload, advance): (Vec<u8>, u32) = match codec {
                    Codec::Opus => (OPUS_SILENCE.to_vec(), 4_800),
                    Codec::Pcmu => (vec![0xff; 160], 800),
                    Codec::Pcma => (vec![0xd5; 160], 800),
                    _ if dt.meta.kind == MediaKind::Audio => continue,
                    // header-only RTP: receivers treat it as padding
                    _ => (Vec::new(), 9_000),
                };
                let out = dt.munger.next_blank(advance, u64::from(fastrand::u16(1..16_000)), fastrand::u32(..));
                dt.last_forward = Some(now);
                let mut api = pc.rtc.direct_api();
                let Some(tx) = api.stream_tx_by_mid(mid, None) else { continue };
                if !dt.tx_configured {
                    tx.set_unpaced(true);
                    dt.tx_configured = true;
                }
                tx.write_rtp(RtpWrite::new(pt.into(), out.seq.into(), out.ts, now, payload).marker(true));
                touched.push(s.pc);
            }
        }
        for pc in touched {
            self.mark_dirty(pc);
        }
    }

    /// PLI/FIR from a subscriber: ask the publisher for a keyframe.
    pub(crate) fn on_sub_keyframe_request(&mut self, pc_id: PcId, mid: Mid, now: Instant) {
        let Some(sub) = self.sub_by_pc.get(&pc_id).copied() else { return };
        let Some((track, layer, codec)) = self.subs.get(&sub).and_then(|s| {
            s.downtracks.iter().find(|(_, dt)| dt.mid == Some(mid)).map(|(t, dt)| (*t, dt.selector.current().unwrap_or(0), dt.codec))
        }) else {
            return;
        };
        self.want_keyframe(track, layer, codec, now);
    }

    /// Bandwidth estimate for a hosted subscriber connection: greedy
    /// allocation in subscription order — every video downtrack gets the
    /// highest layer whose advertised bitrate fits the remaining budget.
    pub(crate) fn on_sub_bwe(&mut self, pc_id: PcId, estimate: u64) {
        const DEFAULT_RATES: [u64; 3] = [150_000, 500_000, 1_500_000];
        let Some(sub) = self.sub_by_pc.get(&pc_id).copied() else { return };
        let allow_pause = self.cfg.allow_pause;
        let Some(s) = self.subs.get_mut(&sub) else { return };
        let mut remaining = estimate;
        let mut tracks: Vec<TrackRef> = s.downtracks.keys().copied().collect();
        tracks.sort();
        let mut changes: Vec<(TrackRef, bool)> = Vec::new();
        for t in tracks {
            let Some(dt) = s.downtracks.get_mut(&t) else { continue };
            if dt.meta.kind != MediaKind::Video {
                remaining = remaining.saturating_sub(64_000);
                continue;
            }
            if dt.disabled {
                continue;
            }
            let rate = |i: usize| dt.meta.layer_rates.get(i).copied().filter(|r| *r > 0).unwrap_or(DEFAULT_RATES[i.min(2)]);
            let desired = dt.selector.desired_max() as usize;
            let fits = (0..=desired.min(2)).rev().find(|i| rate(*i) <= remaining);
            // resume only with 10 % headroom so a borderline estimate doesn't flap
            let paused = allow_pause
                && match fits {
                    None => true,
                    Some(_) if dt.bw_paused => rate(0) + rate(0) / 10 > remaining,
                    Some(_) => false,
                };
            let chosen = fits.unwrap_or(0);
            if !paused {
                remaining = remaining.saturating_sub(rate(chosen));
            }
            dt.selector.set_allocated_max(chosen as u8);
            if paused != dt.bw_paused {
                dt.bw_paused = paused;
                dt.selector.set_paused(paused);
                changes.push((t, paused));
            }
        }
        if changes.is_empty() {
            return;
        }
        let now = Instant::now();
        let mut states = Vec::with_capacity(changes.len());
        for (t, paused) in changes {
            let Some(dt) = self.subs.get(&sub).and_then(|s| s.downtracks.get(&t)) else { continue };
            states.push(pb::StreamStateInfo {
                participant_sid: dt.meta.publisher_sid.clone(),
                track_sid: dt.meta.track_sid.clone(),
                state: if paused { pb::StreamState::Paused } else { pb::StreamState::Active } as i32,
            });
            if !paused
                && let Some(l) = dt.selector.needs_keyframe() {
                    let codec = dt.codec;
                    self.want_keyframe(t, l, codec, now);
                }
        }
        self.sub_signal(sub, Resp::StreamStateUpdate(pb::StreamStateUpdate { stream_states: states }), now);
    }

    /// Flush queued cross-shard messages, batched per destination and lane
    /// (order within a lane is preserved).
    pub(crate) fn flush_outbox(&mut self) {
        if self.outbox.is_empty() {
            return;
        }
        let Some(tx) = self.relay_tx.as_ref() else {
            self.outbox.clear();
            return;
        };
        let mut msgs = std::mem::take(&mut self.outbox);
        // stable: keeps per-lane order
        msgs.sort_by_key(|(s, m)| (*s, m.lane()));
        let mut batch: Vec<Relay> = Vec::new();
        let mut current: Option<(u16, Lane)> = None;
        let mut dropped = (0u64, 0u64);
        let mut send = |to: (u16, Lane), batch: Vec<Relay>| {
            let n = batch.len() as u64;
            if !tx(to.0, batch, to.1) && to.1 == Lane::Media {
                dropped.0 += 1;
                dropped.1 += n;
            }
        };
        for (shard, m) in msgs.drain(..) {
            let key = (shard, m.lane());
            if let Some(c) = current.filter(|c| *c != key) {
                send(c, std::mem::take(&mut batch));
            }
            current = Some(key);
            batch.push(m);
        }
        if let Some(c) = current {
            send(c, batch);
        }
        self.outbox = msgs; // keep the allocation
        if dropped.0 > 0 {
            self.relay_dropped_batches += dropped.0;
            self.relay_dropped_msgs += dropped.1;
            tracing::debug!(batches = dropped.0, msgs = dropped.1, "cross-shard media dropped (destination behind)");
        }
    }
}
