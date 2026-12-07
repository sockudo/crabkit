//! Publishing, subscribing, negotiation and RTP forwarding.

use std::sync::Arc;
use std::time::{Duration, Instant};

use crabkit_proto as pb;
use crabkit_sfu::Codec;
use crabkit_sfu::audio_level::AudioLevel;
use crabkit_sfu::selector::{layer_for_dimensions, layer_for_quality};
use pb::signal_response::Message as Resp;
use str0m::media::{Direction, KeyframeRequestKind, MediaKind, Mid};
use str0m::rtp::{RtpPacket, Ssrc};

use crate::engine::Engine;
use crate::fanout::{DownMeta, DownState, Relay, RelayPacket};
use crate::ids;
use crate::pc::PcId;
use crate::state::{Encoding, PendingTrack, Pid, PublishedTrack, TrackKey, layer_for_rid};

pub(crate) const KEYFRAME_THROTTLE: Duration = Duration::from_millis(500);
/// LiveKit `cMaxPendingTracks`.
const MAX_PENDING_TRACKS: usize = 20;
/// Published + pending media tracks per participant.
pub(crate) const MAX_TRACKS_PER_PARTICIPANT: usize = 128;
/// Backup-codec publications awaiting their m-line, per participant.
const MAX_PENDING_BACKUPS: usize = 16;
/// UpdateTrackSettings for one participant are applied at most this often;
/// requests arriving faster are coalesced (latest per track wins) and applied
/// on the next tick.
pub(crate) const TRACK_SETTINGS_INTERVAL: Duration = Duration::from_millis(50);
/// Track sids looked at per UpdateTrackSettings / UpdateSubscription.
pub(crate) const MAX_SIDS_PER_REQUEST: usize = 1024;

fn str0m_codec(c: str0m::format::Codec) -> (Codec, &'static str) {
    use str0m::format::Codec as C;
    match c {
        C::Opus => (Codec::Opus, "audio/opus"),
        C::PCMU => (Codec::Pcmu, "audio/PCMU"),
        C::PCMA => (Codec::Pcma, "audio/PCMA"),
        C::G722 => (Codec::G722, "audio/G722"),
        C::H264 => (Codec::H264, "video/H264"),
        C::H265 => (Codec::H265, "video/H265"),
        C::Vp8 => (Codec::Vp8, "video/VP8"),
        C::Vp9 => (Codec::Vp9, "video/VP9"),
        C::Av1 => (Codec::Av1, "video/AV1"),
        C::Rtx => (Codec::Rtx, "video/rtx"),
        _ => (Codec::Other, ""),
    }
}

/// First codec of `preferred` (primary first) that the remote accepted on
/// `mid`, with the payload type to send it with.
pub(crate) fn resolve_codec(rtc: &str0m::Rtc, mid: Mid, preferred: &[Codec]) -> Option<(Codec, u8)> {
    let media = rtc.media(mid)?;
    let negotiated: Vec<(u8, Codec)> =
        media.remote_pts().iter().filter_map(|pt| codec_of_pt(rtc, **pt).map(|(c, _)| (**pt, c))).collect();
    preferred.iter().find_map(|want| negotiated.iter().find(|(_, c)| c == want).map(|(pt, c)| (*c, *pt)))
}

fn codec_mime(c: Codec) -> &'static str {
    match c {
        Codec::Opus => "audio/opus",
        Codec::Red => "audio/red",
        Codec::Pcmu => "audio/PCMU",
        Codec::Pcma => "audio/PCMA",
        Codec::G722 => "audio/G722",
        Codec::Vp8 => "video/VP8",
        Codec::Vp9 => "video/VP9",
        Codec::H264 => "video/H264",
        Codec::H265 => "video/H265",
        Codec::Av1 => "video/AV1",
        Codec::Rtx => "video/rtx",
        Codec::Other => "",
    }
}

/// The codec `pt` carries. str0m folds RED onto its primary codec (Opus's
/// params hold the RED payload type), so a RED payload type is matched there.
fn codec_of_pt(rtc: &str0m::Rtc, pt: u8) -> Option<(Codec, &'static str)> {
    rtc.codec_config().params().iter().find_map(|p| {
        if *p.pt() == pt {
            Some(str0m_codec(p.spec().codec))
        } else if p.red().is_some_and(|red| *red == pt) {
            Some((Codec::Red, "audio/red"))
        } else {
            None
        }
    })
}

/// Every payload type the remote may send on `media`, with its codec. RED never
/// shows in `remote_pts` (str0m folds it onto its primary), so each negotiated
/// primary's RED payload type is added after it.
fn media_pt_codecs(rtc: &str0m::Rtc, media: &str0m::media::Media) -> Vec<(u8, Codec)> {
    let mut out = Vec::new();
    for pt in media.remote_pts() {
        let Some((codec, _)) = codec_of_pt(rtc, **pt) else {
            continue;
        };
        out.push((**pt, codec));
        if let Some(red) = red_pt_of(rtc, **pt)
            && !out.iter().any(|(p, _)| *p == red)
        {
            out.push((red, Codec::Red));
        }
    }
    out
}

/// The RED payload type negotiated over primary payload type `pt`, if any.
pub(crate) fn red_pt_of(rtc: &str0m::Rtc, pt: u8) -> Option<u8> {
    rtc.codec_config()
        .find(|p| *p.pt() == pt)
        .and_then(|p| p.red())
        .map(|red| *red)
}

/// LiveKit `IsRedEnabled`: whether the publisher should send this audio track
/// in RED. A RED codec declared first enables it; otherwise `disable_red`
/// decides (the LiveKit SDKs set it for every end-to-end encrypted track, as
/// encrypted RED can't be split for subscribers without RED).
pub(crate) fn red_enabled(info: &pb::TrackInfo) -> bool {
    info.codecs
        .first()
        .is_some_and(|c| Codec::from_mime(&c.mime_type) == Codec::Red)
        || !info.disable_red
}

impl Engine {
    // ---------------------------------------------------------------- publish

    /// `AddTrackRequest` from the client.
    pub(crate) fn add_track(&mut self, pid: Pid, req: pb::AddTrackRequest) {
        let Some(p) = self.parts.get_mut(&pid) else { return };
        let source = pb::TrackSource::try_from(req.source).unwrap_or(pb::TrackSource::Unknown);
        let typ = pb::TrackType::try_from(req.r#type).unwrap_or(pb::TrackType::Audio);
        let reject = |p: &crate::state::Participant, reason: pb::request_response::Reason, msg: &str| {
            if p.protocol() > 14 {
                p.send(Resp::RequestResponse(pb::RequestResponse {
                    reason: reason as i32,
                    message: msg.into(),
                    request: Some(pb::request_response::Request::AddTrack(req.clone())),
                    ..Default::default()
                }));
            }
        };
        if !p.grants.video().can_publish_source(source) || !p.permission.can_publish {
            reject(p, pb::request_response::Reason::NotAllowed, "publishing not allowed");
            return;
        }
        if typ == pb::TrackType::Data {
            reject(p, pb::request_response::Reason::UnsupportedType, "unsupported track type");
            return;
        }
        if p.pending_tracks.len() >= MAX_PENDING_TRACKS {
            reject(p, pb::request_response::Reason::LimitExceeded, "too many pending tracks");
            return;
        }
        if req.sid.is_empty() && p.published.len() + p.pending_tracks.len() >= MAX_TRACKS_PER_PARTICIPANT {
            reject(p, pb::request_response::Reason::LimitExceeded, "too many tracks");
            return;
        }
        if !req.sid.is_empty() {
            // additional (backup) codec for an already published track
            let found = self.track_sids.get(&req.sid).copied().filter(|k| p.published.contains(k));
            match found {
                Some(key) => {
                    let info = self.tracks[&key].info.clone();
                    let cids = std::iter::once(&req.cid).chain(req.simulcast_codecs.iter().map(|c| &c.cid));
                    for cid in cids {
                        if cid.is_empty() || p.pending_backups.iter().any(|(c, k)| c == cid && *k == key) {
                            continue;
                        }
                        if p.pending_backups.len() >= MAX_PENDING_BACKUPS {
                            reject(p, pb::request_response::Reason::LimitExceeded, "too many pending tracks");
                            return;
                        }
                        p.pending_backups.push((cid.clone(), key));
                    }
                    p.send(Resp::TrackPublished(pb::TrackPublishedResponse { cid: req.cid.clone(), track: Some(info) }));
                    self.match_unbound_media(pid);
                }
                None => reject(p, pb::request_response::Reason::NotFound, "track not found"),
            }
            return;
        }
        if let Some(existing) = p.pending_tracks.iter().find(|t| t.cid == req.cid) {
            // duplicate request for a pending cid: answer with the same info
            let info = existing.info.clone();
            p.send(Resp::TrackPublished(pb::TrackPublishedResponse { cid: req.cid.clone(), track: Some(info) }));
            return;
        }
        let sid = ids::new_track_id(typ, source);
        let mut layers = req.layers.clone();
        layers.sort_by_key(|l| l.quality);
        for l in &mut layers {
            l.ssrc = 0;
            l.rid.clear();
            l.spatial_layer = 0;
        }
        let stream = if !req.stream.is_empty() {
            req.stream.clone()
        } else {
            match source {
                pb::TrackSource::Camera | pb::TrackSource::Microphone => "camera".into(),
                pb::TrackSource::ScreenShare | pb::TrackSource::ScreenShareAudio => "screen".into(),
                pb::TrackSource::Unknown => "unknown".into(),
            }
        };
        let mut audio_features = req.audio_features.clone();
        if req.stereo && !audio_features.contains(&(pb::AudioTrackFeature::TfStereo as i32)) {
            audio_features.push(pb::AudioTrackFeature::TfStereo as i32);
        }
        if req.disable_dtx && !audio_features.contains(&(pb::AudioTrackFeature::TfNoDtx as i32)) {
            audio_features.push(pb::AudioTrackFeature::TfNoDtx as i32);
        }
        audio_features.dedup();
        let codecs = if req.simulcast_codecs.is_empty() {
            vec![pb::SimulcastCodecInfo {
                cid: req.cid.clone(),
                layers: layers.clone(),
                video_layer_mode: pb::video_layer::Mode::OneSpatialLayerPerStream as i32,
                ..Default::default()
            }]
        } else {
            req.simulcast_codecs
                .iter()
                .map(|c| {
                    let mime = if c.codec.contains('/') {
                        c.codec.clone()
                    } else if typ == pb::TrackType::Video {
                        format!("video/{}", c.codec)
                    } else {
                        format!("audio/{}", c.codec)
                    };
                    let svc = Codec::from_mime(&mime).is_svc();
                    pb::SimulcastCodecInfo {
                        mime_type: mime,
                        cid: c.cid.clone(),
                        layers: if c.layers.is_empty() { layers.clone() } else { c.layers.clone() },
                        video_layer_mode: if svc {
                            pb::video_layer::Mode::MultipleSpatialLayersPerStream as i32
                        } else {
                            pb::video_layer::Mode::OneSpatialLayerPerStream as i32
                        },
                        ..Default::default()
                    }
                })
                .collect()
        };
        let simulcast = typ == pb::TrackType::Video && layers.len() > 1;
        let info = pb::TrackInfo {
            sid: sid.clone(),
            r#type: typ as i32,
            name: req.name.clone(),
            muted: req.muted,
            width: req.width,
            height: req.height,
            simulcast,
            disable_dtx: req.disable_dtx,
            source: source as i32,
            layers,
            codecs,
            stereo: req.stereo,
            disable_red: req.disable_red,
            encryption: req.encryption,
            stream,
            backup_codec_policy: req.backup_codec_policy,
            audio_features,
            ..Default::default()
        };
        p.send(Resp::TrackPublished(pb::TrackPublishedResponse { cid: req.cid.clone(), track: Some(info.clone()) }));
        let _ = sid;
        p.pending_tracks.push(PendingTrack { cid: req.cid.clone(), info });
        // media might already be flowing for this cid
        self.match_unbound_media(pid);
    }

    /// A new m-line from the client's publisher offer.
    pub(crate) fn on_media_added(&mut self, pc_id: PcId, mid: Mid, kind: MediaKind, dir: Direction, now: Instant) {
        tracing::debug!(?pc_id, %mid, ?kind, ?dir, "media added");
        if let Some(p) = self.parts.get_mut(&pc_id.pid()) {
            if dir == Direction::SendOnly {
                // single-PC recv-only slot: tracked from the offer SDP itself
                // (see `bind_free_mids`), not here
                return;
            }
            if !p.unbound_mids().contains(&mid) {
                p.unbound.push((mid, kind));
            }
        }
        self.match_unbound_media(pc_id.pid());
        let _ = now;
    }

    /// A publisher m-line changed direction (pion reuses recv-only transceivers
    /// for new publications in single-PC mode: `recvonly` → `sendrecv`).
    pub(crate) fn on_media_changed(&mut self, pc_id: PcId, mid: Mid, dir: Direction, now: Instant) {
        let receives = matches!(dir, Direction::RecvOnly | Direction::SendRecv);
        let Some(p) = self.parts.get_mut(&pc_id.pid()) else { return };
        let published = p.published.iter().any(|k| self.tracks.get(k).is_some_and(|t| t.mids.iter().any(|(m, _)| *m == mid)));
        if receives && !published && !p.unbound_mids().contains(&mid) {
            let kind = self.pcs.get(&pc_id).and_then(|pc| pc.rtc.media(mid)).map(|m| m.kind());
            if let Some(kind) = kind {
                p.unbound.push((mid, kind));
                let sub = crate::fanout::SubId { home: self.shard, pid: pc_id.pid() };
                if let Some(s) = self.subs.get_mut(&sub) {
                    s.free_mids.retain(|(m, _)| *m != mid);
                }
                self.match_unbound_media(pc_id.pid());
            }
        }
        let _ = now;
    }

    /// Bind parked m-lines to pending AddTrackRequests (by msid track id → cid,
    /// falling back to the first pending track of the same kind).
    fn match_unbound_media(&mut self, pid: Pid) {
        loop {
            let Some(p) = self.parts.get(&pid) else { return };
            let Some(pc) = self.pcs.get(&p.publisher) else { return };
            let mut bound = None;
            let mut backup = None;
            for (i, (mid, kind)) in p.unbound.iter().enumerate() {
                let Some(media) = pc.rtc.media(*mid) else { continue };
                if media.direction() == Direction::Inactive {
                    continue;
                }
                let msid_track = media.track_id().to_owned();
                if let Some(bi) = p.pending_backups.iter().position(|(cid, _)| *cid == msid_track) {
                    let codec = media
                        .remote_pts()
                        .iter()
                        .find_map(|pt| codec_of_pt(&pc.rtc, **pt).filter(|(c, _)| *c != Codec::Rtx));
                    let pt_codecs = media_pt_codecs(&pc.rtc, media);
                    backup = Some((i, bi, *mid, codec, pt_codecs));
                    break;
                }
                let want_type = if *kind == MediaKind::Audio { pb::TrackType::Audio } else { pb::TrackType::Video } as i32;
                let found = p
                    .pending_tracks
                    .iter()
                    .position(|t| t.cid == msid_track || t.info.codecs.iter().any(|c| c.cid == msid_track))
                    .or_else(|| p.pending_tracks.iter().position(|t| t.info.r#type == want_type));
                if let Some(ti) = found {
                    let (codec, mime) = media
                        .remote_pts()
                        .iter()
                        .find_map(|pt| codec_of_pt(&pc.rtc, **pt).filter(|(c, _)| *c != Codec::Rtx))
                        .unwrap_or((Codec::Other, ""));
                    let pt_codecs = media_pt_codecs(&pc.rtc, media);
                    bound = Some((i, ti, *mid, *kind, codec, mime, pt_codecs));
                    break;
                }
            }
            if let Some((ui, bi, mid, codec, pt_codecs)) = backup {
                let p = self.parts.get_mut(&pid).unwrap();
                p.unbound.remove(ui);
                let (_, key) = p.pending_backups.remove(bi);
                if let (Some(t), Some((codec, mime))) = (self.tracks.get_mut(&key), codec) {
                    if !t.mids.iter().any(|(m, _)| *m == mid) {
                        t.mids.push((mid, codec));
                    }
                    for (pt, c) in pt_codecs {
                        if !t.pt_codecs.contains(&(pt, c)) {
                            t.pt_codecs.push((pt, c));
                        }
                    }
                    for c in &mut t.info.codecs {
                        if Codec::from_mime(&c.mime_type) == codec {
                            c.mid = mid.to_string();
                            c.mime_type = mime.to_owned();
                        }
                    }
                    if !t.codecs.contains(&codec) {
                        t.codecs.push(codec);
                    }
                    let publisher = t.publisher;
                    tracing::debug!(track = %t.info.sid, ?codec, %mid, "backup codec published");
                    self.touch_info(publisher);
                }
                continue;
            }
            let Some((ui, ti, mid, kind, codec, mime, pt_codecs)) = bound else { return };
            let p = self.parts.get_mut(&pid).unwrap();
            p.unbound.remove(ui);
            let pending = p.pending_tracks.remove(ti);
            self.publish_track(pid, pending, mid, kind, codec, mime, pt_codecs);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_track(
        &mut self,
        pid: Pid,
        pending: PendingTrack,
        mid: Mid,
        kind: MediaKind,
        codec: Codec,
        mime: &str,
        pt_codecs: Vec<(u8, Codec)>,
    ) {
        self.agents_on_first_publish(pid);
        let key = TrackKey(self.next_id());
        // a codec declared by the client (simulcast_codecs) beats the
        // m-line's first payload type; the first packet confirms either way
        let declared = pending.info.codecs.first().map(|c| Codec::from_mime(&c.mime_type)).filter(|c| *c != Codec::Other);
        let (codec, mime) = match declared {
            Some(c) if pt_codecs.iter().any(|(_, pc)| *pc == c) => (c, codec_mime(c)),
            _ => (codec, mime),
        };
        let p = self.parts.get_mut(&pid).unwrap();
        let mut info = pending.info;
        info.mid = mid.to_string();
        info.mime_type = mime.to_owned();
        for c in &mut info.codecs {
            if c.mime_type.is_empty() || Codec::from_mime(&c.mime_type) == codec {
                c.mime_type = mime.to_owned();
                c.mid = mid.to_string();
            }
        }
        for (i, l) in info.layers.iter_mut().enumerate() {
            l.spatial_layer = i as i32;
            l.rid = ["q", "h", "f"].get(i).copied().unwrap_or("").to_owned();
        }
        let audio_level = (kind == MediaKind::Audio).then(|| AudioLevel::new(self.cfg.audio, 48_000));
        let mut codecs: Vec<Codec> = info
            .codecs
            .iter()
            .map(|c| Codec::from_mime(&c.mime_type))
            .filter(|c| *c != Codec::Other)
            .collect();
        if codecs.first() != Some(&codec) {
            codecs.retain(|c| *c != codec);
            codecs.insert(0, codec);
        }
        let room = p.room.clone();
        let muted = info.muted;
        p.published.push(key);
        let was_publisher = p.is_publisher;
        p.is_publisher = true;
        let track = PublishedTrack {
            key,
            publisher: pid,
            room: room.clone(),
            info,
            mid,
            mids: vec![(mid, codec)],
            codecs,
            kind,
            codec,
            pt_codecs,
            encodings: Vec::new(),
            subscribers: Default::default(),
            fan_shards: Vec::new(),
            sub_states: Default::default(),
            layer_counts: Vec::new(),
            ssrc_keys: Vec::new(),
            remote_subs: Vec::new(),
            link_subs: Vec::new(),
            proxy: None,
            audio_level,
            muted,
            first_subscriber_notified: false,
            dynacast_sent: Vec::new(),
            dynacast_downgrade_at: None,
        };
        let track_info = track.info.clone();
        self.insert_track(track);
        self.touch_info(pid);
        if !was_publisher {
            self.refresh_room_counts(&room);
        }

        // auto-subscribe everyone else in the room
        let others: Vec<Pid> = self
            .rooms
            .get(&room)
            .map(|r| r.participants.iter().copied().filter(|o| *o != pid).collect())
            .unwrap_or_default();
        for o in others {
            let Some(op) = self.parts.get(&o) else { continue };
            let wants = op.wanted.contains(&track_info.sid);
            if (op.auto_subscribe && op.ready()) || wants {
                self.subscribe(o, key);
            }
        }
        let p = &self.parts[&pid];
        let (psid, pident) = (p.sid.clone(), p.identity.clone());
        let room_info = self.rooms.get(&room).map(|r| pb::Room { sid: r.info.sid.clone(), name: r.info.name.clone(), ..Default::default() });
        let sid = track_info.sid.clone();
        self.webhook("track_published", |e| {
            e.room = room_info;
            e.participant = Some(pb::ParticipantInfo { sid: psid, identity: pident, ..Default::default() });
            e.track = Some(track_info);
        });
        self.egress_on_publish(pid, &sid);
    }

    /// Remove a published track and tear down its downtracks.
    pub(crate) fn unpublish_track(&mut self, key: TrackKey, notify_publisher: bool) {
        let subs = self.tracks.get(&key).map(|t| t.subscribers.clone()).unwrap_or_default();
        for sub in subs {
            self.unsubscribe(sub, key);
        }
        self.drop_remote_subs(key, Instant::now());
        let Some(track) = self.remove_track(key) else { return };
        let pid = track.publisher;
        if let Some(p) = self.parts.get_mut(&pid) {
            p.published.retain(|k| *k != key);
            p.pending_backups.retain(|(_, k)| *k != key);
            if notify_publisher {
                if p.protocol() > 6 {
                    p.send(Resp::TrackUnpublished(pb::TrackUnpublishedResponse { track_sid: track.info.sid.clone() }));
                } else {
                    p.send(Resp::Mute(pb::MuteTrackRequest { sid: track.info.sid.clone(), muted: true }));
                }
            }
            let (psid, pident) = (p.sid.clone(), p.identity.clone());
            let room_info = self
                .rooms
                .get(&track.room)
                .map(|r| pb::Room { sid: r.info.sid.clone(), name: r.info.name.clone(), ..Default::default() });
            let info = track.info.clone();
            self.webhook("track_unpublished", |e| {
                e.room = room_info;
                e.participant = Some(pb::ParticipantInfo { sid: psid, identity: pident, ..Default::default() });
                e.track = Some(info);
            });
            self.touch_info(pid);
        }
        for (pc, ssrc) in &track.ssrc_keys {
            if self.ssrc_map.get(&(*pc, *ssrc)).is_some_and(|(k, _, _)| *k == key) {
                self.ssrc_map.remove(&(*pc, *ssrc));
            }
        }
    }

    /// Add a track to the shard (and the sid index).
    pub(crate) fn insert_track(&mut self, track: PublishedTrack) {
        self.track_sids.insert(track.info.sid.clone(), track.key);
        self.tracks.insert(track.key, track);
    }

    /// Remove a track from the shard (and the sid index).
    pub(crate) fn remove_track(&mut self, key: TrackKey) -> Option<PublishedTrack> {
        let t = self.tracks.remove(&key)?;
        if self.track_sids.get(&t.info.sid) == Some(&key) {
            self.track_sids.remove(&t.info.sid);
        }
        Some(t)
    }

    /// Tracks currently published in `room` (except `except`'s), via the
    /// room's participants rather than every track on the shard.
    pub(crate) fn room_tracks(&self, room: &str, except: Option<Pid>) -> Vec<TrackKey> {
        let Some(r) = self.rooms.get(room) else { return Vec::new() };
        r.participants
            .iter()
            .filter(|p| Some(**p) != except)
            .filter_map(|p| self.parts.get(p))
            .flat_map(|p| p.published.iter().copied())
            .filter(|k| self.tracks.get(k).is_some_and(|t| t.room == room))
            .collect()
    }

    // -------------------------------------------------------------- subscribe

    pub(crate) fn subscribe(&mut self, sub: Pid, key: TrackKey) {
        let Some(track) = self.tracks.get(&key) else { return };
        if track.publisher == sub {
            return;
        }
        let Some(p) = self.parts.get(&sub) else { return };
        if p.closed || !p.permission.can_subscribe || p.subscribed.contains(&key) {
            return;
        }
        let Some(host) = p.sub_host else { return };
        if !self.has_subscription_capacity(sub, track.kind) {
            // LiveKit: held back until a subscription of that kind ends
            let p = self.parts.get_mut(&sub).unwrap();
            if !p.sub_limited.contains(&key) {
                p.sub_limited.push(key);
            }
            return;
        }
        if !self.may_subscribe(sub, key) {
            if let Some(p) = self.parts.get_mut(&sub)
                && !p.denied.contains(&key) {
                    p.denied.push(key);
                }
            self.send_permission_update(sub, key, false);
            return;
        }
        let Some(p) = self.parts.get(&sub) else { return };
        let adaptive = p.adaptive_stream;
        let meta = DownMeta {
            track_sid: track.info.sid.clone(),
            publisher_sid: self.parts.get(&track.publisher).map(|pp| pp.sid.clone()).unwrap_or_default(),
            kind: track.kind,
            codecs: track.codecs.clone(),
            layer_rates: track.info.layers.iter().map(|l| u64::from(l.bitrate)).collect(),
            available: track.encodings.iter().map(|e| (e.codec, e.layer)).collect(),
            adaptive_stream: adaptive,
            encrypted: track.info.encryption != pb::encryption::Type::None as i32,
        };
        let sid = track.info.sid.clone();
        let publisher = track.publisher;
        let desired_max = if adaptive && track.kind == MediaKind::Video { 0 } else { 3 };
        let sub_id = self.sub_id(sub);
        let track_ref = self.track_ref(key);
        let p = self.parts.get_mut(&sub).unwrap();
        p.subscribed.push(key);
        p.wanted.remove(&sid);
        p.sub_limited.retain(|k| *k != key);
        let track = self.tracks.get_mut(&key).unwrap();
        track.subscribers.insert(sub);
        track.add_fan_shard(host);
        track.set_sub_state(sub_id, DownState { codec: None, desired_max, disabled: false });
        let now = Instant::now();
        // a proxy track subscribes at its source before reporting what it needs
        self.proxy_subscribers_changed(key);
        self.relay(host, Relay::AddDown { sub: sub_id, track: track_ref, meta: Box::new(meta) }, now);
        self.update_dynacast(key, now);
        let Some(track) = self.tracks.get_mut(&key) else { return };
        // first subscriber → tell the publisher (track_subscribed)
        if !track.first_subscriber_notified {
            track.first_subscriber_notified = true;
            if let Some(pp) = self.parts.get(&publisher) {
                let rust_old = pp.client.sdk == pb::client_info::Sdk::Rust as i32 && pp.protocol() < 10;
                if !rust_old {
                    pp.send(Resp::TrackSubscribed(pb::TrackSubscribed { track_sid: sid }));
                }
            }
        }
    }

    pub(crate) fn unsubscribe(&mut self, sub: Pid, key: TrackKey) {
        let Some(p) = self.parts.get_mut(&sub) else { return };
        p.sub_limited.retain(|k| *k != key);
        let Some(i) = p.subscribed.iter().position(|k| *k == key) else { return };
        p.subscribed.swap_remove(i);
        p.settings_pending.remove(&key);
        let host = p.sub_host;
        let sub_id = self.sub_id(sub);
        let mut kind = None;
        if let Some(t) = self.tracks.get_mut(&key) {
            kind = Some(t.kind);
            t.subscribers.remove(&sub);
            t.remove_sub_state(&sub_id);
            if let Some(h) = host {
                t.remove_fan_shard(h);
            }
        }
        let now = Instant::now();
        if let Some(h) = host {
            let track = self.track_ref(key);
            self.relay(h, Relay::RemoveDown { sub: sub_id, track }, now);
        }
        self.proxy_subscribers_changed(key);
        self.update_dynacast(key, now);
        if let Some(kind) = kind {
            self.retry_limited(sub, kind);
        }
    }

    /// `limit.subscription_limit_{video,audio}` (LiveKit semantics: 0 = no
    /// limit; over the limit a subscription waits for a free slot).
    fn has_subscription_capacity(&self, sub: Pid, kind: MediaKind) -> bool {
        let limit = match kind {
            MediaKind::Video => self.cfg.limit.subscription_limit_video,
            MediaKind::Audio => self.cfg.limit.subscription_limit_audio,
        };
        if limit <= 0 {
            return true;
        }
        let Some(p) = self.parts.get(&sub) else { return false };
        let n = p.subscribed.iter().filter(|k| self.tracks.get(k).is_some_and(|t| t.kind == kind)).count();
        n < limit as usize
    }

    /// A subscription of `kind` ended: subscribe the next one held back by
    /// the subscription limit.
    fn retry_limited(&mut self, sub: Pid, kind: MediaKind) {
        let Some(p) = self.parts.get_mut(&sub) else { return };
        if p.closed || p.sub_limited.is_empty() {
            return;
        }
        let tracks = &self.tracks;
        p.sub_limited.retain(|k| tracks.contains_key(k));
        let next = p.sub_limited.iter().copied().find(|k| tracks.get(k).is_some_and(|t| t.kind == kind));
        if let Some(k) = next {
            p.sub_limited.retain(|x| *x != k);
            self.subscribe(sub, k);
        }
    }

    /// Subscriptions that were requested by sid before the track existed.
    pub(crate) fn subscribe_wanted(&mut self, pid: Pid) {
        let Some(p) = self.parts.get(&pid) else { return };
        if p.wanted.is_empty() {
            return;
        }
        let room = p.room.clone();
        let keys: Vec<TrackKey> = p.wanted.iter().filter_map(|sid| self.track_by_sid(&room, sid)).collect();
        for k in keys {
            self.subscribe(pid, k);
        }
    }

    /// Remember a subscription to a track that does not exist (yet).
    pub(crate) fn want_track(&mut self, pid: Pid, sid: String) {
        let Some(p) = self.parts.get_mut(&pid) else { return };
        if p.wanted.len() < crate::state::MAX_WANTED || p.wanted.contains(&sid) {
            p.wanted.insert(sid);
        }
    }

    pub(crate) fn track_by_sid(&self, room: &str, sid: &str) -> Option<TrackKey> {
        let key = *self.track_sids.get(sid)?;
        self.tracks.get(&key).filter(|t| t.room == room).map(|t| t.key)
    }

    /// Queue `UpdateTrackSettings` for one downtrack (latest per track wins);
    /// [`Engine::flush_track_settings`] applies them.
    pub(crate) fn update_track_settings(&mut self, sub: Pid, key: TrackKey, s: &pb::UpdateTrackSettings) {
        let Some(track) = self.tracks.get(&key) else { return };
        if !self.parts.get(&sub).is_some_and(|p| p.subscribed.contains(&key) && p.sub_host.is_some()) {
            return;
        }
        let desired_max = if track.kind == MediaKind::Video {
            let dims: Vec<(u32, u32)> = track.info.layers.iter().map(|l| (l.width, l.height)).collect();
            if s.width > 0 && !dims.is_empty() {
                Some(layer_for_dimensions(&dims, s.width, s.height))
            } else {
                layer_for_quality(s.quality)
            }
        } else {
            None
        };
        let p = self.parts.get_mut(&sub).unwrap();
        if p.settings_pending.is_empty() {
            self.settings_dirty.push(sub);
        }
        p.settings_pending.insert(key, (s.disabled, desired_max));
    }

    /// Apply `sub`'s queued track settings now if it has not had any applied
    /// within [`TRACK_SETTINGS_INTERVAL`] (else the next tick does).
    pub(crate) fn maybe_flush_track_settings(&mut self, sub: Pid, now: Instant) {
        let due = self
            .parts
            .get(&sub)
            .is_some_and(|p| p.settings_applied.is_none_or(|t| now.saturating_duration_since(t) >= TRACK_SETTINGS_INTERVAL));
        if due {
            self.flush_track_settings(sub, now);
        }
    }

    /// Send `sub`'s queued track settings to its subscriber session host.
    pub(crate) fn flush_track_settings(&mut self, sub: Pid, now: Instant) {
        let Some(p) = self.parts.get_mut(&sub) else { return };
        if p.settings_pending.is_empty() {
            return;
        }
        p.settings_applied = Some(now);
        let pending = std::mem::take(&mut p.settings_pending);
        let Some(host) = p.sub_host else { return };
        let sub_id = self.sub_id(sub);
        for (key, (disabled, desired_max)) in pending {
            if !self.parts.get(&sub).is_some_and(|p| p.subscribed.contains(&key)) {
                continue;
            }
            let msg = Relay::Settings { sub: sub_id, track: self.track_ref(key), disabled, desired_max };
            self.relay(host, msg, now);
        }
    }

    /// Tick: apply every coalesced UpdateTrackSettings.
    pub(crate) fn flush_all_track_settings(&mut self, now: Instant) {
        for sub in std::mem::take(&mut self.settings_dirty) {
            self.flush_track_settings(sub, now);
        }
    }

    // ------------------------------------------------------------- forwarding

    pub(crate) fn on_rtp(&mut self, pc_id: PcId, pkt: RtpPacket, now: Instant) {
        let ssrc = pkt.header.ssrc;
        let (key, layer, codec) = match self.ssrc_map.get(&(pc_id, *ssrc)) {
            Some(v) => *v,
            None => match self.learn_ssrc(pc_id, ssrc, *pkt.header.payload_type, now) {
                Some(v) => v,
                None => return,
            },
        };
        self.forward(key, layer, codec, &pkt, now);
    }

    fn learn_ssrc(&mut self, pc_id: PcId, ssrc: Ssrc, pt: u8, now: Instant) -> Option<(TrackKey, u8, Codec)> {
        let pc = self.pcs.get_mut(&pc_id)?;
        let (mid, rid) = {
            let mut api = pc.rtc.direct_api();
            let rx = api.stream_rx(&ssrc)?;
            (rx.mid(), rx.rid())
        };
        let p = self.parts.get(&pc_id.pid())?;
        tracing::debug!(%mid, ?rid, ssrc = *ssrc, "unknown ssrc");
        let (key, mid_codec) = p.published.iter().find_map(|k| {
            let t = self.tracks.get(k)?;
            t.mids.iter().find(|(m, _)| *m == mid).map(|(_, c)| (*k, *c))
        })?;
        // the codec actually sent wins over the m-line's first payload type
        // (pion lists VP8 first even when the track sends H.264)
        let sent = self.tracks[&key].pt_codecs.iter().find(|(p, _)| *p == pt).map(|(_, c)| *c);
        let codec = match sent {
            Some(c) if c != Codec::Rtx && c != Codec::Red && c != mid_codec => {
                self.correct_codec(key, mid, mid_codec, c, now);
                c
            }
            _ => mid_codec,
        };
        let track = self.tracks.get_mut(&key)?;
        let layer = if track.kind == MediaKind::Video { layer_for_rid(rid, &track.info.layers) } else { 0 };
        if !track.encodings.iter().any(|e| e.ssrc == ssrc) {
            track.encodings.push(Encoding { ssrc, layer, codec, last_keyframe_request: None });
        }
        if !track.ssrc_keys.contains(&(pc_id, *ssrc)) {
            track.ssrc_keys.push((pc_id, *ssrc));
        }
        if self.ssrc_map.insert((pc_id, *ssrc), (key, layer, codec)).is_none()
            && let Some(pc) = self.pcs.get_mut(&pc_id)
        {
            pc.ssrcs.push(*ssrc);
        }
        tracing::debug!(track = %track.info.sid, %mid, ?rid, layer, ?codec, "new encoding");
        // newly seen layer is available to every subscriber of that codec
        self.broadcast_layer(key, codec, layer, true, now);
        Some((key, layer, codec))
    }

    /// The m-line `mid` carries `actual`, not the tentatively assumed codec.
    fn correct_codec(&mut self, key: TrackKey, mid: Mid, assumed: Codec, actual: Codec, now: Instant) {
        let Some(t) = self.tracks.get_mut(&key) else { return };
        tracing::debug!(track = %t.info.sid, ?assumed, ?actual, "codec corrected from first packet");
        for (m, c) in &mut t.mids {
            if *m == mid {
                *c = actual;
            }
        }
        let mime = codec_mime(actual);
        if t.mid == mid {
            t.codec = actual;
            t.info.mime_type = mime.to_owned();
            t.codecs.retain(|c| *c != actual);
            t.codecs.insert(0, actual);
        } else if !t.codecs.contains(&actual) {
            t.codecs.push(actual);
        }
        if t.mids.iter().all(|(_, c)| *c != assumed) {
            t.codecs.retain(|c| *c != assumed);
        }
        for c in &mut t.info.codecs {
            if c.mid == mid.to_string() || Codec::from_mime(&c.mime_type) == assumed {
                c.mime_type = mime.to_owned();
            }
        }
        t.reset_sub_codecs();
        t.dynacast_sent.clear();
        let codecs = t.codecs.clone();
        let shards: Vec<u16> = t.fan_shards.iter().map(|(s, _)| *s).collect();
        let publisher = t.publisher;
        let track = self.track_ref(key);
        for s in shards {
            self.relay(s, Relay::TrackCodecs { track, codecs: codecs.clone() }, now);
        }
        self.link_codecs(key);
        self.touch_info(publisher);
    }

    pub(crate) fn broadcast_layer(&mut self, key: TrackKey, codec: Codec, layer: u8, available: bool, now: Instant) {
        self.link_layer(key, codec, layer, available);
        let Some(t) = self.tracks.get(&key) else { return };
        let shards: Vec<u16> = t.fan_shards.iter().map(|(s, _)| *s).collect();
        let track = self.track_ref(key);
        for s in shards {
            self.relay(s, Relay::LayerAvail { track, codec, layer, available }, now);
        }
    }

    /// One packet from a publisher: observe it, then hand it (once) to every
    /// shard hosting subscribers of the track.
    fn forward(&mut self, key: TrackKey, layer: u8, enc_codec: Codec, pkt: &RtpPacket, now: Instant) {
        let Some(track) = self.tracks.get_mut(&key) else { return };
        if track.fan_shards.is_empty() && track.audio_level.is_none() && track.link_subs.is_empty() {
            return;
        }
        let in_pt = *pkt.header.payload_type;
        let codec = track.pt_codecs.iter().find(|(pt, _)| *pt == in_pt).map_or(enc_codec, |(_, c)| *c);
        if codec == Codec::Rtx {
            return;
        }
        let is_video = track.kind == MediaKind::Video;
        let keyframe = is_video && !pkt.payload.is_empty() && codec.is_keyframe(&pkt.payload);
        if let (Some(al), Some(level)) = (track.audio_level.as_mut(), pkt.header.ext_vals.audio_level) {
            let ms = now.duration_since(self.started).as_millis() as u64;
            al.observe(level.unsigned_abs(), pkt.header.timestamp, ms);
        }
        if track.fan_shards.is_empty() && track.link_subs.is_empty() {
            return;
        }
        let relay = Arc::new(RelayPacket {
            seq: *pkt.seq_no,
            ts: pkt.header.timestamp,
            marker: pkt.header.marker,
            layer,
            codec,
            keyframe,
            payload: pkt.payload.clone(),
            audio_level: pkt.header.ext_vals.audio_level,
            voice_activity: pkt.header.ext_vals.voice_activity,
            video_orientation: pkt.header.ext_vals.video_orientation,
        });
        self.fan_packet(key, relay, now);
    }

    /// A packet of a mirror's proxy track, from its forward link.
    pub(crate) fn fan_relay_packet(&mut self, key: TrackKey, relay: Arc<RelayPacket>, now: Instant) {
        let started = self.started;
        let Some(track) = self.tracks.get_mut(&key) else { return };
        if let (Some(al), Some(level)) = (track.audio_level.as_mut(), relay.audio_level) {
            let ms = now.duration_since(started).as_millis() as u64;
            al.observe(level.unsigned_abs(), relay.ts, ms);
        }
        self.fan_packet(key, relay, now);
    }

    /// Hand a packet (once) to every shard hosting subscribers of the track,
    /// and to its forward links.
    fn fan_packet(&mut self, key: TrackKey, relay: Arc<RelayPacket>, now: Instant) {
        let track_ref = self.track_ref(key);
        let Some(track) = self.tracks.get(&key) else { return };
        if !track.link_subs.is_empty() {
            self.link_packet(track, &relay);
        }
        // remote shards get the packet in the outbox, flushed (batched per
        // destination) once at the end of this processing step
        let shards: smallvec_lite::Shards = track.fan_shards.iter().map(|(s, _)| *s).collect();
        let mut local = false;
        for s in shards.iter() {
            if s == self.shard {
                local = true;
            } else {
                self.outbox.push((s, Relay::Packet { track: track_ref, pkt: relay.clone() }));
            }
        }
        if local {
            self.fan_out(track_ref, &relay, now);
        }
    }

    /// Ask the publisher for a keyframe on `layer` of `codec` (throttled).
    pub(crate) fn request_codec_keyframe(&mut self, key: TrackKey, layer: u8, codec: Option<Codec>, now: Instant) {
        if self.proxy_keyframe(key, layer, codec, now) {
            return;
        }
        let Some(track) = self.tracks.get_mut(&key) else { return };
        let pub_pc = match self.parts.get(&track.publisher) {
            Some(p) => p.publisher,
            None => return,
        };
        let Some(enc) = track
            .encodings
            .iter_mut()
            .find(|e| e.layer == layer && codec.is_none_or(|c| c == e.codec))
        else {
            return;
        };
        if enc.last_keyframe_request.is_some_and(|t| now.duration_since(t) < KEYFRAME_THROTTLE) {
            return;
        }
        enc.last_keyframe_request = Some(now);
        let ssrc = enc.ssrc;
        if let Some(pc) = self.pcs.get_mut(&pub_pc) {
            if let Some(rx) = pc.rtc.direct_api().stream_rx(&ssrc) {
                rx.request_keyframe(KeyframeRequestKind::Pli);
            }
            self.mark_dirty(pub_pc);
        }
    }

    pub(crate) fn on_stream_paused(&mut self, pc_id: PcId, ssrc: Ssrc, _mid: Mid, paused: bool) {
        let Some((key, layer, codec)) = self.ssrc_map.get(&(pc_id, *ssrc)).copied() else { return };
        if self.tracks.get(&key).is_some_and(|t| t.kind == MediaKind::Video) {
            self.broadcast_layer(key, codec, layer, !paused, Instant::now());
        }
    }

    /// Mute/unmute a published track (client request or API).
    pub(crate) fn set_track_muted(&mut self, key: TrackKey, muted: bool) {
        let Some(t) = self.tracks.get_mut(&key) else { return };
        if t.muted == muted {
            return;
        }
        t.muted = muted;
        t.info.muted = muted;
        let publisher = t.publisher;
        self.touch_info(publisher);
    }

    // --------------------------------------------------------------- speakers

    pub(crate) fn update_speakers(&mut self, now: Instant) {
        let interval = Duration::from_millis(u64::from(self.cfg.audio.update_interval_ms.max(100)));
        let now_ms = now.duration_since(self.started).as_millis() as u64;
        let rooms: Vec<String> = self
            .rooms
            .iter()
            .filter(|(_, r)| now.duration_since(r.last_speaker_update) >= interval)
            .map(|(k, _)| k.clone())
            .collect();
        for name in rooms {
            let mut levels: Vec<(String, f32)> = Vec::new();
            let pids = self.rooms[&name].participants.clone();
            for pid in &pids {
                let Some(p) = self.parts.get(pid) else { continue };
                let mut best = 0.0f64;
                for k in &p.published {
                    if let Some(al) = self.tracks.get_mut(k).and_then(|t| t.audio_level.as_mut()) {
                        let (l, active) = al.level(now_ms);
                        if active && l > best {
                            best = l;
                        }
                    }
                }
                if best > 0.0 {
                    levels.push((p.sid.clone(), crabkit_sfu::audio_level::quantize_level(best)));
                }
            }
            levels.sort_by(|a, b| b.1.total_cmp(&a.1));
            let room = self.rooms.get_mut(&name).unwrap();
            room.last_speaker_update = now;
            let mut changed: Vec<pb::SpeakerInfo> = Vec::new();
            for (sid, l) in &levels {
                if !room.speakers.iter().any(|(s, ol)| s == sid && ol == l) {
                    changed.push(pb::SpeakerInfo { sid: sid.clone(), level: *l, active: true });
                }
            }
            for (sid, _) in &room.speakers {
                if !levels.iter().any(|(s, _)| s == sid) {
                    changed.push(pb::SpeakerInfo { sid: sid.clone(), level: 0.0, active: false });
                }
            }
            room.speakers = levels;
            if changed.is_empty() {
                continue;
            }
            self.forward_speakers(&pids, &changed, now);
            let msg = crate::SharedSignal::new(Resp::SpeakersChanged(pb::SpeakersChanged { speakers: changed }));
            for pid in &pids {
                if let Some(p) = self.parts.get(pid)
                    && p.ready() && p.protocol() > 2 {
                        p.send_shared(&msg);
                    }
            }
        }
    }
}

/// Up to 8 shard ids without allocating (fan-out targets per packet).
mod smallvec_lite {
    #[derive(Default)]
    pub struct Shards {
        n: usize,
        inline: [u16; 8],
        spill: Vec<u16>,
    }

    impl FromIterator<u16> for Shards {
        fn from_iter<I: IntoIterator<Item = u16>>(it: I) -> Self {
            let mut s = Shards::default();
            for v in it {
                if s.n < 8 {
                    s.inline[s.n] = v;
                    s.n += 1;
                } else {
                    s.spill.push(v);
                }
            }
            s
        }
    }

    impl Shards {
        pub fn iter(&self) -> impl Iterator<Item = u16> + '_ {
            self.inline[..self.n].iter().copied().chain(self.spill.iter().copied())
        }
    }
}
