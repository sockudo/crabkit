//! `SignalRequest` dispatch.

use std::time::Instant;

use crabkit_proto as pb;
use pb::signal_request::Message as Req;
use pb::signal_response::Message as Resp;
use str0m::Candidate;

use crate::engine::{Engine, ServiceEvent, unix_ms};
use crate::pc::PcRole;
use crate::state::Pid;

impl Engine {
    /// A relayed keepalive (the signal node answered the ping itself).
    pub fn signal_alive(&mut self, pid: Pid, now: Instant) {
        if let Some(p) = self.parts.get_mut(&pid) {
            p.last_signal = now;
        }
    }

    /// Handle one request from a participant's signaling connection.
    pub fn on_signal(&mut self, pid: Pid, req: pb::SignalRequest, now: Instant) {
        let Some(p) = self.parts.get_mut(&pid) else { return };
        if p.closed {
            return;
        }
        p.last_signal = now;
        let Some(msg) = req.message else { return };
        match msg {
            Req::Offer(sd) => self.on_publisher_offer(pid, sd, now),
            Req::Answer(sd) => {
                if let Some(host) = self.parts[&pid].sub_host {
                    let sub = self.sub_id(pid);
                    self.relay(host, crate::fanout::Relay::Answer { sub, sdp: sd.sdp }, now);
                }
            }
            Req::Trickle(t) => self.on_trickle(pid, t),
            Req::AddTrack(req) => self.add_track(pid, req),
            Req::Mute(m) => self.on_mute(pid, m),
            Req::Subscription(s) => self.on_subscription(pid, s),
            Req::TrackSetting(s) => {
                let room = self.parts[&pid].room.clone();
                let mut seen = rustc_hash::FxHashSet::default();
                for sid in s.track_sids.iter().take(crate::media::MAX_SIDS_PER_REQUEST) {
                    if !seen.insert(sid.as_str()) {
                        continue;
                    }
                    if let Some(k) = self.track_by_sid(&room, sid) {
                        // queued, coalesced; the host asks for a keyframe
                        // itself when re-enabled
                        self.update_track_settings(pid, k, &s);
                    } else {
                        self.forwarded_track_settings(pid, sid, &s, now);
                    }
                }
                self.maybe_flush_track_settings(pid, now);
            }
            Req::Leave(_) => self.close_participant(pid, pb::DisconnectReason::ClientInitiated, true),
            Req::UpdateLayers(_) => {} // deprecated, ignored by LiveKit too
            Req::SubscriptionPermission(perm) => self.on_subscription_permission(pid, perm),
            Req::SyncState(s) => {
                if let Some(sub) = s.subscription {
                    self.on_subscription(pid, sub);
                }
            }
            Req::Simulate(sim) => self.on_simulate(pid, sim, now),
            Req::Ping(_) => {
                self.parts[&pid].send(Resp::Pong(unix_ms()));
            }
            Req::PingReq(p) => {
                self.parts[&pid].send(Resp::PongResp(pb::Pong {
                    last_ping_timestamp: p.timestamp,
                    timestamp: unix_ms(),
                }));
            }
            Req::UpdateMetadata(u) => self.on_update_metadata(pid, u),
            Req::UpdateAudioTrack(u) => {
                let room = self.parts[&pid].room.clone();
                if let Some(t) = self.track_by_sid(&room, &u.track_sid).and_then(|k| self.tracks.get_mut(&k)) {
                    t.info.audio_features = u.features;
                    let publisher = t.publisher;
                    self.touch_info(publisher);
                }
            }
            Req::UpdateVideoTrack(u) => {
                let room = self.parts[&pid].room.clone();
                if let Some(t) = self.track_by_sid(&room, &u.track_sid).and_then(|k| self.tracks.get_mut(&k)) {
                    t.info.width = u.width;
                    t.info.height = u.height;
                    let publisher = t.publisher;
                    self.touch_info(publisher);
                }
            }
            Req::PublishDataTrackRequest(r) => self.on_publish_data_track(pid, r),
            Req::UnpublishDataTrackRequest(r) => self.on_unpublish_data_track(pid, r),
            Req::UpdateDataSubscription(r) => self.on_update_data_subscription(pid, r),
            Req::StoreDataBlobRequest(r) => self.on_store_data_blob(pid, r),
            Req::GetDataBlobRequest(r) => self.on_get_data_blob(pid, r),
        }
        self.process(now);
    }

    pub(crate) fn on_publisher_offer(&mut self, pid: Pid, sd: pb::SessionDescription, now: Instant) {
        let pc_id = self.parts[&pid].publisher;
        let Some(pc) = self.pcs.get_mut(&pc_id) else { return };
        let answer = match pc.accept_offer(&sd.sdp) {
            Ok(a) => a,
            Err(e) => {
                tracing::warn!(?pid, "publisher offer rejected: {e}");
                return;
            }
        };
        self.sync_ufrag(pc_id);
        let Some(pc) = self.pcs.get_mut(&pc_id) else { return };
        let candidates = pc.local_candidates_json();
        // str0m surfaces MediaAdded/MediaChanged on the next tick: run it now so
        // tracks are bound before we answer
        let _ = pc.rtc.handle_input(str0m::Input::Timeout(now));
        self.mark_dirty(pc_id);
        self.process(now);
        let single_pc = self.parts.get(&pid).is_some_and(|p| p.single_pc);
        let msids = if single_pc {
            // free slots = recv-only m-lines of this offer not already carrying a downtrack
            let slots = crate::pc::offered_recvonly(&sd.sdp);
            let sub = self.sub_id(pid);
            self.bind_free_mids(sub, slots, now)
        } else {
            Vec::new()
        };
        let Some(p) = self.parts.get(&pid) else { return };
        let mut mid_to_track_id: std::collections::HashMap<String, String> = p
            .published
            .iter()
            .filter_map(|k| self.tracks.get(k))
            .map(|t| (t.mid.to_string(), t.info.sid.clone()))
            .collect();
        for (mid, _, track) in &msids {
            mid_to_track_id.insert(mid.clone(), track.clone());
        }
        let mut sdp = answer.to_sdp_string();
        if !msids.is_empty() {
            sdp = crate::pc::rewrite_msids(&sdp, &msids);
        }
        let no_red: Vec<String> = crate::pc::offered_audio_tracks(&sd.sdp)
            .into_iter()
            .filter(|(mid, cid)| {
                self.offered_track_info(pid, mid, cid)
                    .is_some_and(|i| !crate::media::red_enabled(i))
            })
            .map(|(mid, _)| mid)
            .collect();
        if !no_red.is_empty() {
            sdp = crate::pc::demote_red(&sdp, &no_red);
        }
        p.send(Resp::Answer(pb::SessionDescription {
            r#type: "answer".into(),
            sdp,
            id: sd.id,
            mid_to_track_id,
        }));
        let n = candidates.len();
        for (i, c) in candidates.into_iter().enumerate() {
            p.send(Resp::Trickle(pb::TrickleRequest {
                candidate_init: c,
                target: pb::SignalTarget::Publisher as i32,
                r#final: i + 1 == n,
            }));
        }
    }

    /// The track an offered m-section `mid` (msid track id `cid`) publishes:
    /// already bound to it, else the pending AddTrackRequest it will bind to
    /// (as `match_unbound_media` matches them). str0m raises MediaAdded only
    /// once the connection is up, so the first answer goes out before binding.
    fn offered_track_info(&self, pid: Pid, mid: &str, cid: &str) -> Option<&pb::TrackInfo> {
        let p = self.parts.get(&pid)?;
        let bound = p
            .published
            .iter()
            .filter_map(|k| self.tracks.get(k))
            .find(|t| t.mids.iter().any(|(m, _)| m.to_string() == mid))
            .map(|t| &t.info);
        let audio = pb::TrackType::Audio as i32;
        bound
            .or_else(|| {
                p.pending_tracks
                    .iter()
                    .find(|t| t.cid == cid || t.info.codecs.iter().any(|c| c.cid == cid))
                    .map(|t| &t.info)
            })
            .or_else(|| {
                p.pending_tracks
                    .iter()
                    .find(|t| t.info.r#type == audio)
                    .map(|t| &t.info)
            })
    }

    fn on_trickle(&mut self, pid: Pid, t: pb::TrickleRequest) {
        #[derive(serde::Deserialize)]
        struct Init {
            #[serde(default)]
            candidate: String,
        }
        let Ok(init) = sonic_rs::from_str::<Init>(&t.candidate_init) else {
            let p = &self.parts[&pid];
            p.send(Resp::RequestResponse(pb::RequestResponse {
                reason: pb::request_response::Reason::UnclassifiedError as i32,
                message: "invalid candidate".into(),
                request: Some(pb::request_response::Request::Trickle(t)),
                ..Default::default()
            }));
            return;
        };
        if init.candidate.is_empty() {
            return; // end-of-candidates
        }
        let p = &self.parts[&pid];
        let raw = init.candidate.strip_prefix("a=").unwrap_or(&init.candidate).to_owned();
        if t.target == PcRole::Subscriber as i32 && !p.single_pc {
            if let Some(host) = p.sub_host {
                let sub = self.sub_id(pid);
                self.relay(host, crate::fanout::Relay::Trickle { sub, candidate: raw }, Instant::now());
            }
            return;
        }
        let Some(pc) = self.pcs.get_mut(&p.publisher) else { return };
        let raw = raw.as_str();
        match Candidate::from_sdp_string(raw) {
            Ok(c) => pc.rtc.add_remote_candidate(c),
            Err(e) => tracing::debug!(?pid, "unparseable candidate {raw}: {e}"),
        }
    }

    fn on_mute(&mut self, pid: Pid, m: pb::MuteTrackRequest) {
        let room = self.parts[&pid].room.clone();
        match self.track_by_sid(&room, &m.sid).filter(|k| self.tracks[k].publisher == pid) {
            Some(k) => self.set_track_muted(k, m.muted),
            None => {
                let p = &self.parts[&pid];
                if p.protocol() > 14 {
                    p.send(Resp::RequestResponse(pb::RequestResponse {
                        reason: pb::request_response::Reason::NotFound as i32,
                        message: "track not found".into(),
                        request: Some(pb::request_response::Request::Mute(m)),
                        ..Default::default()
                    }));
                }
            }
        }
    }

    pub(crate) fn on_subscription(&mut self, pid: Pid, s: pb::UpdateSubscription) {
        tracing::debug!(?pid, ?s, "update subscription");
        let room = self.parts[&pid].room.clone();
        let mut seen = rustc_hash::FxHashSet::default();
        let sids: Vec<String> = s
            .track_sids
            .iter()
            .chain(s.participant_tracks.iter().flat_map(|pt| pt.track_sids.iter()))
            .filter(|sid| seen.insert(sid.as_str()))
            .take(crate::media::MAX_SIDS_PER_REQUEST)
            .cloned()
            .collect();
        for sid in sids {
            match self.track_by_sid(&room, &sid) {
                Some(k) if s.subscribe => self.subscribe(pid, k),
                Some(k) => self.unsubscribe(pid, k),
                None if self.forwarded_subscription(pid, &sid, s.subscribe, Instant::now()) => {}
                None if s.subscribe => self.want_track(pid, sid),
                None => {
                    if let Some(p) = self.parts.get_mut(&pid) {
                        p.wanted.remove(&sid);
                    }
                }
            }
        }
    }

    fn on_update_metadata(&mut self, pid: Pid, u: pb::UpdateParticipantMetadata) {
        let max_meta = self.cfg.limit.max_metadata_size as usize;
        let max_attr = self.cfg.limit.max_attributes_size as usize;
        let max_name = self.cfg.limit.max_participant_name_length;
        let p = self.parts.get_mut(&pid).unwrap();
        let respond = |p: &crate::state::Participant, reason: pb::request_response::Reason, msg: &str| {
            if reason != pb::request_response::Reason::Ok || p.protocol() > 14 {
                p.send(Resp::RequestResponse(pb::RequestResponse {
                    request_id: u.request_id,
                    reason: reason as i32,
                    message: msg.into(),
                    request: Some(pb::request_response::Request::UpdateMetadata(u.clone())),
                }));
            }
        };
        if !p.permission.can_update_metadata {
            respond(p, pb::request_response::Reason::NotAllowed, "does not have permission to update own metadata");
            return;
        }
        // LiveKit checks the attributes as they would be after the update
        if max_name > 0 && u.name.len() > max_name {
            respond(p, pb::request_response::Reason::LimitExceeded, "exceeds name length limit");
            return;
        }
        if max_meta > 0 && u.metadata.len() > max_meta {
            respond(p, pb::request_response::Reason::LimitExceeded, "exceeds metadata size limit");
            return;
        }
        if max_attr > 0 && merged_attributes_size(&p.attributes, &u.attributes) > max_attr {
            respond(p, pb::request_response::Reason::LimitExceeded, "exceeds attributes size limit");
            return;
        }
        if !u.name.is_empty() {
            p.name = u.name.clone();
        }
        if !u.metadata.is_empty() {
            p.metadata = u.metadata.clone();
        }
        for (k, v) in &u.attributes {
            if v.is_empty() {
                p.attributes.remove(k);
            } else {
                p.attributes.insert(k.clone(), v.clone());
            }
        }
        respond(p, pb::request_response::Reason::Ok, "");
        let (room, identity) = (p.room.clone(), p.identity.clone());
        self.touch_info_now(pid);
        self.events.push(ServiceEvent::ClaimsChanged { room, identity });
    }
}

/// SimulateScenario speaker updates: minimum spacing per participant.
const SIMULATE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
/// SimulateScenario speaker updates: longest simulated speaking time.
const SIMULATE_MAX_SECS: u64 = 3600;

/// Size (LiveKit: key + value bytes of non-`lk.` keys) of `current` after
/// applying `update` (empty value = delete).
pub(crate) fn merged_attributes_size(
    current: &std::collections::HashMap<String, String>,
    update: &std::collections::HashMap<String, String>,
) -> usize {
    let size = |k: &str, v: &str| if k.starts_with("lk.") { 0 } else { k.len() + v.len() };
    let mut total: usize = current.iter().filter(|(k, _)| !update.contains_key(*k)).map(|(k, v)| size(k, v)).sum();
    total += update.iter().filter(|(_, v)| !v.is_empty()).map(|(k, v)| size(k, v)).sum::<usize>();
    total
}

impl Engine {
    /// `SimulateScenario` (used by SDK test suites and chaos testing).
    fn on_simulate(&mut self, pid: Pid, sim: pb::SimulateScenario, now: Instant) {
        use pb::simulate_scenario::Scenario;
        let Some(scenario) = sim.scenario else { return };
        match scenario {
            Scenario::SpeakerUpdate(secs) => {
                // open to every participant like LiveKit, but each broadcast
                // reaches the whole room: at most one per participant per
                // SIMULATE_INTERVAL, one pending "off" per participant
                let p = self.parts.get_mut(&pid).unwrap();
                if p.last_simulate.is_some_and(|t| now.saturating_duration_since(t) < SIMULATE_INTERVAL) {
                    return;
                }
                p.last_simulate = Some(now);
                let sid = p.sid.clone();
                let room = p.room.clone();
                self.broadcast_speakers(&room, vec![pb::SpeakerInfo { sid: sid.clone(), level: 0.9, active: true }]);
                let secs = (secs.max(0) as u64).min(SIMULATE_MAX_SECS);
                let at = now + std::time::Duration::from_secs(secs);
                self.simulated_speaker_off.insert((room, sid), at);
            }
            // drop the participant without a leave: the client's resume fails
            // and it performs a full reconnect
            Scenario::NodeFailure(_) | Scenario::Migration(_) => {
                self.close_participant(pid, pb::DisconnectReason::StateMismatch, false);
            }
            Scenario::ServerLeave(_) => {
                self.close_participant(pid, pb::DisconnectReason::ServerShutdown, true);
            }
            Scenario::LeaveRequestFullReconnect(_) => {
                let p = &self.parts[&pid];
                let leave = crate::session::leave_request(
                    p.protocol(),
                    pb::DisconnectReason::StateMismatch,
                    pb::leave_request::Action::Reconnect,
                );
                p.send(Resp::Leave(leave));
                self.close_participant(pid, pb::DisconnectReason::StateMismatch, false);
            }
            Scenario::SwitchCandidateProtocol(proto) => self.on_switch_candidate_protocol(pid, proto, now),
            Scenario::SubscriberBandwidth(_)
            | Scenario::DisconnectSignalOnResume(_)
            | Scenario::DisconnectSignalOnResumeNoMessages(_) => {}
        }
    }

    pub(crate) fn broadcast_speakers(&mut self, room: &str, speakers: Vec<pb::SpeakerInfo>) {
        let Some(r) = self.rooms.get(room) else { return };
        let msg = crate::SharedSignal::new(Resp::SpeakersChanged(pb::SpeakersChanged { speakers }));
        for pid in &r.participants {
            if let Some(p) = self.parts.get(pid)
                && p.ready() && p.protocol() > 2 {
                    p.send_shared(&msg);
                }
        }
    }
}
