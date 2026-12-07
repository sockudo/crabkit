//! Room-to-room APIs: `MoveParticipant` and `ForwardParticipant` (LiveKit
//! Cloud's semantics; open-source livekit-server answers "not implemented").
//!
//! **Move** takes a connected participant out of its room and into another.
//! When both rooms live on this shard it happens in place: the participant
//! keeps its connections and published tracks, gets `RoomMovedResponse`
//! (destination room, a token for it, its participants), and subscriptions
//! are rebuilt for the new room. A destination elsewhere is reached by
//! [`Engine::migrate_participant`]: the same response, then a reconnect
//! request so the client rejoins the destination with the new token.
//!
//! **Forward** mirrors a participant into another room: a participant with
//! the same sid, identity and tracks (kind detail `FORWARDED`) appears there,
//! follows every change of the source, and leaves with it. Its tracks stay
//! homed on the source's shard; subscribers in the destination receive them
//! through the fan-out relay ([`Relay::FwdSub`] and friends), so the
//! destination room may live on any shard of this node.

use std::time::Instant;

use crabkit_proto as pb;
use crabkit_sfu::selector::{layer_for_dimensions, layer_for_quality};
use pb::signal_response::Message as Resp;
use str0m::media::MediaKind;

use crate::ApiError;
use crate::engine::{Engine, ServiceEvent};
use crate::fanout::{DownMeta, DownState, Relay, SubId, TrackRef};
use crate::pc::{PcId, PcRole};
use crate::queue::LocalQueue;
use crate::state::{Participant, ParticipantState, Pid, TrackKey};

/// The destination side of a forwarded participant.
pub struct Shadow {
    /// the source's home shard and participant
    pub home: u16,
    pub src: Pid,
    /// the source's info, as last reported
    pub info: pb::ParticipantInfo,
    /// the source's tracks: (key on the home shard, sid)
    pub tracks: Vec<(TrackKey, String)>,
    /// fed by a link from another node (its tracks are local proxies)
    pub link: Option<crate::link::LinkId>,
    /// the room the source is in
    pub src_room: String,
}

/// A move destination: its room and participants (for `RoomMovedResponse`).
#[derive(Debug, Clone, Default)]
pub struct MoveSnapshot {
    pub room: pb::Room,
    pub participants: Vec<pb::ParticipantInfo>,
}

fn create_req(name: &str) -> pb::CreateRoomRequest {
    pb::CreateRoomRequest { name: name.to_owned(), ..Default::default() }
}

impl Engine {
    // ================================================================ move

    /// The destination of a move, created (with defaults) if needed.
    pub fn move_snapshot(&mut self, room: &str, now: Instant) -> Result<MoveSnapshot, ApiError> {
        let r = self.get_or_create_room(&create_req(room), now);
        if r.closed {
            return Err(ApiError::FailedPrecondition("room has already closed"));
        }
        let info = r.info.clone();
        let pids = r.participants.clone();
        let participants = pids
            .into_iter()
            .filter(|p| self.parts.get(p).is_some_and(|p| !p.hidden && !p.closed))
            .map(|p| self.participant_info(p))
            .collect();
        self.process(now);
        Ok(MoveSnapshot { room: info, participants })
    }

    fn movable(&self, room: &str, identity: &str) -> Result<Pid, ApiError> {
        let pid = self.participant_by_identity(room, identity).ok_or(ApiError::NotFound("participant not found"))?;
        let p = &self.parts[&pid];
        if p.closed {
            return Err(ApiError::NotFound("participant not found"));
        }
        if p.forward.is_some() {
            return Err(ApiError::InvalidArgument("cannot move or forward a forwarded participant".into()));
        }
        Ok(pid)
    }

    /// Move `identity` from `room` to `dest` (both on this shard) without
    /// reconnecting. `token` is the participant's token for `dest`.
    pub fn move_participant(&mut self, room: &str, identity: &str, dest: &str, token: String, now: Instant) -> Result<(), ApiError> {
        let pid = self.movable(room, identity)?;
        let snapshot = self.move_snapshot(dest, now)?;
        let max = snapshot.room.max_participants;
        if max > 0 && !self.parts[&pid].dependent {
            let n = self.rooms[dest].participants.iter().filter(|p| self.parts.get(p).is_some_and(|p| !p.dependent)).count();
            if n as u32 >= max {
                return Err(ApiError::FailedPrecondition("room has exceeded its max participants"));
            }
        }
        if let Some(old) = self.participant_by_identity(dest, identity) {
            self.close_participant(old, pb::DisconnectReason::DuplicateIdentity, true);
        }

        // ---- leave the source room
        let p = &self.parts[&pid];
        let (subscribed, remote, published) = (p.subscribed.clone(), p.remote_subs.clone(), p.published.clone());
        let own_data: Vec<String> = p.data_tracks.iter().map(|(_, s)| s.clone()).collect();
        let data_subs: Vec<String> = p.data_subs.iter().map(|s| s.track_sid.clone()).collect();
        for key in subscribed {
            self.unsubscribe(pid, key);
        }
        for tr in remote {
            self.fwd_unsub(pid, tr, now);
        }
        for key in &published {
            // subscribers in the source room; forwarded rooms keep theirs
            for s in self.tracks.get(key).map(|t| t.subscribers.clone()).unwrap_or_default() {
                self.unsubscribe(s, *key);
            }
        }
        for sid in data_subs {
            self.unsubscribe_data(pid, &sid);
        }
        for sid in &own_data {
            let subs: Vec<Pid> =
                self.data_tracks.get(sid).map(|t| t.subscribers.iter().map(|(s, _)| *s).collect()).unwrap_or_default();
            for s in subs {
                self.unsubscribe_data(s, sid);
            }
        }
        self.agents_on_leave(room, identity);
        let p = self.parts.get_mut(&pid).expect("checked");
        p.wanted.clear();
        p.denied.clear();
        let mut left = self.participant_info(pid);
        left.state = ParticipantState::Disconnected as i32;
        left.disconnect_reason = pb::DisconnectReason::Migration as i32;
        let (hidden, dependent) = (self.parts[&pid].hidden, self.parts[&pid].dependent);
        let local_sub = self.parts[&pid].sub_host == Some(self.shard);
        if let Some(r) = self.rooms.get_mut(room) {
            r.participants.retain(|x| *x != pid);
            r.by_identity.remove(identity);
            if local_sub {
                r.local_subs = r.local_subs.saturating_sub(1);
            }
            if !dependent {
                r.last_left = Some(now);
            }
        }
        if !hidden {
            let mut list = Vec::new();
            self.push_participant_update(room, left.clone(), false, &mut list);
            self.send_participant_updates(room, list);
        }
        let room_info = self.rooms.get(room).map(|r| r.info.clone());
        self.webhook("participant_left", |e| {
            e.room = room_info;
            e.participant = Some(left);
        });
        if self.cfg.participant_store {
            self.events.push(ServiceEvent::ParticipantGone { room: room.to_owned(), identity: identity.to_owned(), store: true });
        }

        // ---- join the destination
        let p = self.parts.get_mut(&pid).expect("checked");
        p.room = dest.to_owned();
        if let Some(v) = p.grants.video.as_mut() {
            v.room = dest.to_owned();
        }
        let recorder = p.recorder;
        for key in &published {
            if let Some(t) = self.tracks.get_mut(key) {
                t.room = dest.to_owned();
            }
        }
        for sid in &own_data {
            if let Some(t) = self.data_tracks.get_mut(sid) {
                t.room = dest.to_owned();
            }
        }
        let r = self.rooms.get_mut(dest).expect("created");
        r.participants.push(pid);
        r.by_identity.insert(identity.to_owned(), pid);
        if local_sub {
            r.local_subs += 1;
        }
        if !dependent {
            r.ever_joined = true;
        }
        self.refresh_room_counts(room);
        self.refresh_room_counts(dest);
        if recorder {
            self.refresh_active_recording(room);
            self.refresh_active_recording(dest);
        }
        self.touch_info(pid);
        let info = self.participant_info(pid);
        let room_info = self.rooms.get(dest).map(|r| r.info.clone());
        self.parts[&pid].send(Resp::RoomMoved(pb::RoomMovedResponse {
            room: room_info.clone(),
            token,
            participant: Some(info.clone()),
            other_participants: snapshot.participants.into_iter().filter(|o| o.identity != identity).collect(),
        }));
        self.webhook("participant_joined", |e| {
            e.room = room_info;
            e.participant = Some(info);
        });

        // ---- subscriptions in the destination
        let p = &self.parts[&pid];
        if p.auto_subscribe && p.permission.can_subscribe {
            let keys: Vec<TrackKey> = self.room_tracks(dest, Some(pid));
            for k in keys {
                self.subscribe(pid, k);
            }
            self.subscribe_forwarded(pid, now);
        }
        let others: Vec<Pid> = self.rooms[dest].participants.iter().copied().filter(|o| *o != pid).collect();
        for o in &others {
            let Some(op) = self.parts.get(o) else { continue };
            if op.auto_subscribe && op.ready() && op.forward.is_none() {
                for key in &published {
                    self.subscribe(*o, *key);
                }
            }
            if self.parts.get(o).is_some_and(|op| op.auto_subscribe_data_track) {
                for sid in &own_data {
                    self.subscribe_data(*o, sid);
                }
            }
        }
        self.auto_subscribe_data_tracks(pid);
        self.agents_on_join(pid);
        self.process(now);
        Ok(())
    }

    /// Move to a room on another shard or node: tell the participant where
    /// it went and have it reconnect there with `moved.token`.
    pub fn migrate_participant(&mut self, room: &str, identity: &str, mut moved: pb::RoomMovedResponse, now: Instant) -> Result<(), ApiError> {
        let pid = self.movable(room, identity)?;
        if let Some(dest) = moved.room.as_ref().map(|r| r.name.clone())
            && let Some(v) = self.parts.get_mut(&pid).and_then(|p| p.grants.video.as_mut()) {
                v.room = dest;
            }
        let p = &self.parts[&pid];
        moved.participant = Some(self.participant_info(pid));
        moved.other_participants.retain(|o| o.identity != identity);
        let protocol = p.protocol();
        p.send(Resp::RefreshToken(moved.token.clone()));
        p.send(Resp::RoomMoved(moved));
        let leave =
            crate::session::leave_request(protocol, pb::DisconnectReason::Migration, pb::leave_request::Action::Reconnect);
        p.send(Resp::Leave(leave));
        self.close_participant(pid, pb::DisconnectReason::Migration, false);
        self.process(now);
        Ok(())
    }

    // ================================================================ forward: source side

    /// Mirror `identity` of `room` into `dest`, a room on shard `dest_home`.
    pub fn forward_participant(&mut self, room: &str, identity: &str, dest: &str, dest_home: u16, now: Instant) -> Result<(), ApiError> {
        let pid = self.movable(room, identity)?;
        let list = self.forwards.entry(pid).or_default();
        if !list.iter().any(|(h, r)| *h == dest_home && r == dest) {
            list.push((dest_home, dest.to_owned()));
        }
        self.send_fwd_info(pid, dest_home, dest.to_owned(), now);
        // speaker updates only carry changes: start the mirror with the current level
        let sid = self.parts[&pid].sid.clone();
        let speaking: Vec<pb::SpeakerInfo> = self.rooms[room]
            .speakers
            .iter()
            .filter(|(s, _)| *s == sid)
            .map(|(s, l)| pb::SpeakerInfo { sid: s.clone(), level: *l, active: true })
            .collect();
        if !speaking.is_empty() {
            self.relay(dest_home, Relay::FwdSpeakers { room: dest.to_owned(), speakers: speaking }, now);
        }
        self.process(now);
        Ok(())
    }

    fn send_fwd_info(&mut self, pid: Pid, home: u16, room: String, now: Instant) {
        let Some(p) = self.parts.get(&pid) else { return };
        let tracks = p.published.iter().filter_map(|k| self.tracks.get(k)).map(|t| (t.key, t.info.sid.clone())).collect();
        let info = Box::new(self.participant_info(pid));
        let src_room = p.room.clone();
        let msg = Relay::FwdInfo { room, home: self.shard, src: pid, src_room, info, tracks };
        self.relay(home, msg, now);
    }

    /// Record where a same-node mirror's source is (after its FwdInfo).
    pub(crate) fn set_mirror_source(&mut self, src_room: &str, src: Pid, home: u16) {
        for p in self.parts.values_mut() {
            if let Some(f) = p.forward.as_mut()
                && f.link.is_none()
                && f.src == src
                && f.home == home
            {
                f.src_room = src_room.to_owned();
            }
        }
    }

    /// The room a mirror's source is in (`identity` of `room` is a mirror).
    pub fn mirror_source(&self, room: &str, identity: &str) -> Option<String> {
        let pid = self.participant_by_identity(room, identity)?;
        let f = self.parts.get(&pid)?.forward.as_ref()?;
        (!f.src_room.is_empty()).then(|| f.src_room.clone())
    }

    /// Data addressed to a mirror: deliver it to the source participant
    /// (on this shard, or over the relay / link it came from).
    pub(crate) fn data_to_mirror(&mut self, pid: Pid, kind: crate::pc::ChannelKind, payload: &bytes::Bytes, now: Instant) {
        let Some(f) = self.parts.get(&pid).and_then(|p| p.forward.as_ref()) else { return };
        match f.link {
            Some(link) => self.link_data_back(link, kind, payload),
            None => {
                let (home, src) = (f.home, f.src);
                self.relay(home, Relay::FwdDataBack { src, kind, payload: payload.clone() }, now);
            }
        }
    }

    /// A data packet for a forwarded source, from one of its mirrors' rooms.
    pub(crate) fn deliver_to_source(&mut self, src: Pid, kind: crate::pc::ChannelKind, payload: bytes::Bytes) {
        let Some(p) = self.parts.get(&src).filter(|p| !p.closed && p.forward.is_none()) else { return };
        let (room, identity) = (p.room.clone(), p.identity.clone());
        self.route_data(&room, None, &[identity], kind, payload);
    }

    /// The source's info changed: update its mirrors.
    pub(crate) fn forward_changed(&mut self, pid: Pid, now: Instant) {
        let Some(list) = self.forwards.get(&pid).cloned() else { return };
        for (home, room) in list {
            self.send_fwd_info(pid, home, room, now);
        }
    }

    /// The source left: its mirrors leave too.
    pub(crate) fn forward_source_closed(&mut self, pid: Pid, identity: &str, now: Instant) {
        let Some(list) = self.forwards.remove(&pid) else { return };
        for (home, room) in list {
            self.relay(home, Relay::FwdGone { room, identity: identity.to_owned() }, now);
        }
    }

    /// A subscriber in a forwarded room wants one of this shard's tracks.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_fwd_sub(&mut self, sub: SubId, host: u16, identity: &str, sub_sid: &str, adaptive: bool, key: TrackKey, now: Instant) {
        let Some(t) = self.tracks.get(&key) else { return };
        if t.remote_subs.iter().any(|(s, _)| *s == sub) {
            return;
        }
        // the publisher's subscription permissions, by the subscriber's identity
        if let Some(perm) = self.parts.get(&t.publisher).and_then(|p| p.sub_perm_index.as_ref())
            && !perm.allows(sub_sid, identity, &t.info.sid)
        {
            return;
        }
        let meta = DownMeta {
            track_sid: t.info.sid.clone(),
            publisher_sid: self.parts.get(&t.publisher).map(|p| p.sid.clone()).unwrap_or_default(),
            kind: t.kind,
            codecs: t.codecs.clone(),
            layer_rates: t.info.layers.iter().map(|l| u64::from(l.bitrate)).collect(),
            available: t.encodings.iter().map(|e| (e.codec, e.layer)).collect(),
            adaptive_stream: adaptive,
            encrypted: t.info.encryption != pb::encryption::Type::None as i32,
        };
        let desired_max = if adaptive && t.kind == MediaKind::Video { 0 } else { 3 };
        let (publisher, sid, notified) = (t.publisher, t.info.sid.clone(), t.first_subscriber_notified);
        let track = self.track_ref(key);
        let t = self.tracks.get_mut(&key).expect("checked");
        t.remote_subs.push((sub, host));
        t.add_fan_shard(host);
        t.set_sub_state(sub, DownState { codec: None, desired_max, disabled: false });
        t.first_subscriber_notified = true;
        self.relay(host, Relay::AddDown { sub, track, meta: Box::new(meta) }, now);
        self.update_dynacast(key, now);
        if !notified
            && let Some(pp) = self.parts.get(&publisher) {
                pp.send(Resp::TrackSubscribed(pb::TrackSubscribed { track_sid: sid }));
            }
    }

    pub(crate) fn on_fwd_unsub(&mut self, sub: SubId, key: TrackKey, now: Instant) {
        let Some(t) = self.tracks.get_mut(&key) else { return };
        let Some(i) = t.remote_subs.iter().position(|(s, _)| *s == sub) else { return };
        let (_, host) = t.remote_subs.swap_remove(i);
        t.remove_fan_shard(host);
        t.remove_sub_state(&sub);
        let track = self.track_ref(key);
        self.relay(host, Relay::RemoveDown { sub, track }, now);
        self.update_dynacast(key, now);
    }

    /// A track going away: drop its forwarded subscribers' downtracks.
    pub(crate) fn drop_remote_subs(&mut self, key: TrackKey, now: Instant) {
        let Some(t) = self.tracks.get_mut(&key) else { return };
        let subs = std::mem::take(&mut t.remote_subs);
        let track = self.track_ref(key);
        for (sub, host) in subs {
            self.relay(host, Relay::RemoveDown { sub, track }, now);
        }
    }

    /// Data the source sent also reaches its mirrors' rooms.
    pub(crate) fn forward_data(&mut self, pid: Pid, dest: &[String], kind: crate::pc::ChannelKind, payload: &bytes::Bytes, now: Instant) {
        let Some(list) = self.forwards.get(&pid).cloned() else { return };
        let identity = self.parts[&pid].identity.clone();
        for (home, room) in list {
            let msg = Relay::FwdData { room, identity: identity.clone(), dest: dest.to_vec(), kind, payload: payload.clone() };
            self.relay(home, msg, now);
        }
    }

    /// Speaker changes of forwarded sources among `pids` go to their mirrors.
    pub(crate) fn forward_speakers(&mut self, pids: &[Pid], changed: &[pb::SpeakerInfo], now: Instant) {
        if self.forwards.is_empty() {
            return;
        }
        for pid in pids {
            let Some(list) = self.forwards.get(pid).cloned() else { continue };
            let sid = &self.parts[pid].sid;
            let mine: Vec<pb::SpeakerInfo> = changed.iter().filter(|s| s.sid == *sid).cloned().collect();
            if mine.is_empty() {
                continue;
            }
            for (home, room) in list {
                self.relay(home, Relay::FwdSpeakers { room, speakers: mine.clone() }, now);
            }
        }
    }

    // ================================================================ forward: destination side

    pub(crate) fn on_fwd_info(
        &mut self,
        room: String,
        home: u16,
        src: Pid,
        info: pb::ParticipantInfo,
        tracks: Vec<(TrackKey, String)>,
        now: Instant,
    ) {
        if self.get_or_create_room(&create_req(&room), now).closed {
            return;
        }
        let identity = info.identity.clone();
        let existing = self.participant_by_identity(&room, &identity);
        let pid = match existing {
            Some(pid) if self.parts[&pid].forward.as_ref().is_some_and(|f| f.home == home && f.src == src) => pid,
            other => {
                if let Some(old) = other {
                    self.close_participant(old, pb::DisconnectReason::DuplicateIdentity, true);
                }
                self.create_shadow(&room, home, src, &info, None, now)
            }
        };
        // tracks that went away / appeared
        let old: Vec<(TrackKey, String)> = self.parts[&pid].forward.as_ref().map(|f| f.tracks.clone()).unwrap_or_default();
        let gone: Vec<TrackRef> =
            old.iter().filter(|o| !tracks.iter().any(|n| n.0 == o.0)).map(|(k, _)| TrackRef { home, key: *k }).collect();
        let added: Vec<(TrackKey, String)> = tracks.iter().filter(|n| !old.iter().any(|o| o.0 == n.0)).cloned().collect();
        let p = self.parts.get_mut(&pid).expect("shadow");
        p.name = info.name.clone();
        p.metadata = info.metadata.clone();
        p.attributes = info.attributes.clone();
        p.is_publisher = info.is_publisher;
        if let Some(perm) = &info.permission {
            p.permission = perm.clone();
        }
        let src_room = p.forward.as_ref().map(|f| f.src_room.clone()).unwrap_or_default();
        p.forward = Some(Box::new(Shadow { home, src, info, tracks, link: None, src_room }));
        let members = self.rooms[&room].participants.clone();
        if !gone.is_empty() {
            for m in &members {
                if let Some(mp) = self.parts.get_mut(m) {
                    mp.remote_subs.retain(|tr| !gone.contains(tr));
                }
            }
        }
        for (key, sid) in added {
            let tr = TrackRef { home, key };
            for m in &members {
                let Some(mp) = self.parts.get(m) else { continue };
                let wants = mp.wanted.contains(&sid);
                if mp.forward.is_none() && mp.ready() && mp.permission.can_subscribe && (mp.auto_subscribe || wants) {
                    self.fwd_sub(*m, tr, now);
                }
            }
        }
        self.touch_info(pid);
        self.refresh_room_counts(&room);
        // announce now: messages about the mirror (speakers, data) may follow
        self.broadcast_info_changes();
    }

    pub(crate) fn create_shadow(
        &mut self,
        room: &str,
        home: u16,
        src: Pid,
        info: &pb::ParticipantInfo,
        link: Option<crate::link::LinkId>,
        now: Instant,
    ) -> Pid {
        let pid = Pid(self.next_id());
        let signal = LocalQueue::signal();
        signal.close();
        let mut kind_details = info.kind_details.clone();
        if !kind_details.contains(&(pb::participant_info::KindDetail::Forwarded as i32)) {
            kind_details.push(pb::participant_info::KindDetail::Forwarded as i32);
        }
        let p = Participant {
            pid,
            room: room.to_owned(),
            sid: info.sid.clone(),
            identity: info.identity.clone(),
            name: info.name.clone(),
            metadata: info.metadata.clone(),
            attributes: info.attributes.clone(),
            grants: Default::default(),
            permission: info.permission.clone().unwrap_or_default(),
            kind: info.kind,
            kind_details,
            client: Default::default(),
            state: ParticipantState::Active,
            joined_at_ms: crate::engine::unix_ms(),
            version: 0,
            info_dirty: false,
            info_immediate: false,
            is_publisher: info.is_publisher,
            disconnect_reason: 0,
            auto_subscribe: false,
            adaptive_stream: false,
            subscriber_primary: false,
            signal,
            publisher: PcId::new(pid, PcRole::Publisher),
            sub_host: None,
            sub_connected: false,
            sub_ever_connected: false,
            pending_tracks: Vec::new(),
            unbound: Vec::new(),
            single_pc: false,
            pending_backups: Vec::new(),
            published: Vec::new(),
            subscribed: Vec::new(),
            wanted: Default::default(),
            sub_limited: Vec::new(),
            settings_pending: Default::default(),
            settings_applied: None,
            last_simulate: None,
            data_tokens: (crate::data::DATA_BURST_BYTES, now),
            last_reliable_seq: 0,
            last_signal: now,
            created: now,
            closed: false,
            hidden: false,
            dependent: false,
            recorder: false,
            one_shot: true,
            whip_offer: None,
            net: Default::default(),
            quality: 0,
            quality_score: 100.0,
            quality_sent: false,
            sub_perm: None,
            sub_perm_index: None,
            denied: Vec::new(),
            data_tracks: Vec::new(),
            data_subs: Vec::new(),
            next_data_handle: 0,
            auto_subscribe_data_track: false,
            blobs: Vec::new(),
            ice_servers: Vec::new(),
            forward: Some(Box::new(Shadow { home, src, info: info.clone(), tracks: Vec::new(), link, src_room: String::new() })),
            remote_subs: Vec::new(),
        };
        self.parts.insert(pid, p);
        let r = self.rooms.get_mut(room).expect("created");
        r.participants.push(pid);
        r.by_identity.insert(info.identity.clone(), pid);
        r.ever_joined = true;
        let mut joined = self.participant_info(pid);
        joined.state = ParticipantState::Active as i32;
        let room_info = self.rooms.get(room).map(|r| r.info.clone());
        self.webhook("participant_joined", |e| {
            e.room = room_info;
            e.participant = Some(joined);
        });
        pid
    }

    /// `ParticipantInfo` of a forwarded participant: the source's, marked.
    pub(crate) fn shadow_info(&self, p: &Participant, f: &Shadow) -> pb::ParticipantInfo {
        let mut info = f.info.clone();
        info.version = p.version;
        info.state = p.state as i32;
        info.disconnect_reason = p.disconnect_reason;
        if !info.kind_details.contains(&(pb::participant_info::KindDetail::Forwarded as i32)) {
            info.kind_details.push(pb::participant_info::KindDetail::Forwarded as i32);
        }
        info
    }

    /// Remove a forwarded participant (source gone, RemoveParticipant,
    /// room closed); `stop` also ends the forward at the source.
    pub(crate) fn remove_shadow(&mut self, pid: Pid, reason: pb::DisconnectReason, stop: bool, now: Instant) {
        let Some(link) = self.parts.get(&pid).and_then(|p| p.forward.as_ref()).map(|f| f.link) else { return };
        if let Some(link) = link {
            // its proxy tracks go first (their subscribers are dropped)
            if stop {
                self.link_shadow_removed(link, pid);
            } else {
                self.unpublish_link_proxies(link);
            }
        }
        let Some(p) = self.parts.get_mut(&pid) else { return };
        let Some(f) = p.forward.take() else { return };
        p.closed = true;
        p.state = ParticipantState::Disconnected;
        p.disconnect_reason = reason as i32;
        p.version += 1;
        let room = p.room.clone();
        let identity = p.identity.clone();
        let refs: Vec<TrackRef> = f.tracks.iter().map(|(k, _)| TrackRef { home: f.home, key: *k }).collect();
        let mut info = f.info.clone();
        info.state = ParticipantState::Disconnected as i32;
        info.disconnect_reason = reason as i32;
        info.version = p.version;
        let members = self.rooms.get(&room).map(|r| r.participants.clone()).unwrap_or_default();
        for m in &members {
            let has: Vec<TrackRef> =
                self.parts.get(m).map(|mp| mp.remote_subs.iter().filter(|t| refs.contains(t)).copied().collect()).unwrap_or_default();
            for tr in has {
                self.fwd_unsub(*m, tr, now);
            }
        }
        if stop && f.link.is_none() {
            self.relay(f.home, Relay::FwdStop { src: f.src, home: self.shard, room: room.clone() }, now);
        }
        if let Some(r) = self.rooms.get_mut(&room) {
            r.participants.retain(|x| *x != pid);
            if r.by_identity.get(&identity) == Some(&pid) {
                r.by_identity.remove(&identity);
                if self.cfg.participant_store {
                    self.events.push(ServiceEvent::ParticipantGone { room: room.clone(), identity: identity.clone(), store: true });
                }
            }
            r.last_left = Some(now);
        }
        let mut list = Vec::new();
        self.push_participant_update(&room, info.clone(), false, &mut list);
        self.send_participant_updates(&room, list);
        let room_info = self.rooms.get(&room).map(|r| r.info.clone());
        self.webhook("participant_left", |e| {
            e.room = room_info;
            e.participant = Some(info);
        });
        self.parts.remove(&pid);
        self.refresh_room_counts(&room);
    }

    pub(crate) fn on_fwd_gone(&mut self, room: &str, identity: &str, now: Instant) {
        if let Some(pid) = self.participant_by_identity(room, identity)
            && self.parts[&pid].forward.is_some() {
                self.remove_shadow(pid, pb::DisconnectReason::ClientInitiated, false, now);
            }
    }

    pub(crate) fn on_fwd_stop(&mut self, src: Pid, home: u16, room: &str) {
        if let Some(list) = self.forwards.get_mut(&src) {
            list.retain(|(h, r)| !(*h == home && r == room));
            if list.is_empty() {
                self.forwards.remove(&src);
            }
        }
    }

    /// Subscribe a destination participant to a forwarded track.
    fn fwd_sub(&mut self, pid: Pid, tr: TrackRef, now: Instant) {
        let Some(p) = self.parts.get_mut(&pid) else { return };
        let Some(host) = p.sub_host else { return };
        if p.closed || p.remote_subs.contains(&tr) {
            return;
        }
        p.remote_subs.push(tr);
        let (identity, sid, adaptive) = (p.identity.clone(), p.sid.clone(), p.adaptive_stream);
        let sub = self.sub_id(pid);
        self.relay(tr.home, Relay::FwdSub { sub, host, identity, sid, adaptive, track: tr }, now);
    }

    fn fwd_unsub(&mut self, pid: Pid, tr: TrackRef, now: Instant) {
        let Some(p) = self.parts.get_mut(&pid) else { return };
        let Some(i) = p.remote_subs.iter().position(|t| *t == tr) else { return };
        p.remote_subs.swap_remove(i);
        let sub = self.sub_id(pid);
        self.relay(tr.home, Relay::FwdUnsub { sub, track: tr }, now);
    }

    /// Unsubscribe from every forwarded track (the participant is leaving).
    pub(crate) fn drop_forwarded_subs(&mut self, pid: Pid, now: Instant) {
        let refs = self.parts.get(&pid).map(|p| p.remote_subs.clone()).unwrap_or_default();
        for tr in refs {
            self.fwd_unsub(pid, tr, now);
        }
    }

    /// Auto-subscribe a participant to the forwarded tracks of its room.
    pub(crate) fn subscribe_forwarded(&mut self, pid: Pid, now: Instant) {
        let Some(room) = self.parts.get(&pid).map(|p| p.room.clone()) else { return };
        let refs: Vec<TrackRef> = self.rooms.get(&room).map_or_else(Vec::new, |r| {
            r.participants
                .iter()
                .filter_map(|o| self.parts.get(o)?.forward.as_ref())
                .flat_map(|f| f.tracks.iter().map(|(k, _)| TrackRef { home: f.home, key: *k }))
                .collect()
        });
        for tr in refs {
            self.fwd_sub(pid, tr, now);
        }
    }

    /// A forwarded track of `room` by sid.
    pub(crate) fn forwarded_track_by_sid(&self, room: &str, sid: &str) -> Option<(TrackRef, pb::TrackInfo)> {
        let r = self.rooms.get(room)?;
        r.participants.iter().filter_map(|o| self.parts.get(o)?.forward.as_ref()).find_map(|f| {
            let (key, _) = f.tracks.iter().find(|(_, s)| s == sid)?;
            let info = f.info.tracks.iter().find(|t| t.sid == sid).cloned().unwrap_or_default();
            Some((TrackRef { home: f.home, key: *key }, info))
        })
    }

    /// `UpdateSubscription` for a forwarded track (false: not one).
    pub(crate) fn forwarded_subscription(&mut self, pid: Pid, sid: &str, subscribe: bool, now: Instant) -> bool {
        let Some(room) = self.parts.get(&pid).map(|p| p.room.clone()) else { return false };
        let Some((tr, _)) = self.forwarded_track_by_sid(&room, sid) else { return false };
        if subscribe {
            self.fwd_sub(pid, tr, now);
        } else {
            self.fwd_unsub(pid, tr, now);
        }
        true
    }

    /// `UpdateTrackSettings` for a forwarded track (false: not one).
    pub(crate) fn forwarded_track_settings(&mut self, pid: Pid, sid: &str, s: &pb::UpdateTrackSettings, now: Instant) -> bool {
        let Some(room) = self.parts.get(&pid).map(|p| p.room.clone()) else { return false };
        let Some((tr, info)) = self.forwarded_track_by_sid(&room, sid) else { return false };
        let Some(host) = self.parts.get(&pid).filter(|p| p.remote_subs.contains(&tr)).and_then(|p| p.sub_host) else {
            return true;
        };
        let desired_max = if info.r#type == pb::TrackType::Video as i32 {
            let dims: Vec<(u32, u32)> = info.layers.iter().map(|l| (l.width, l.height)).collect();
            if s.width > 0 && !dims.is_empty() {
                Some(layer_for_dimensions(&dims, s.width, s.height))
            } else {
                layer_for_quality(s.quality)
            }
        } else {
            None
        };
        let sub = self.sub_id(pid);
        self.relay(host, Relay::Settings { sub, track: tr, disabled: s.disabled, desired_max }, now);
        true
    }
}
