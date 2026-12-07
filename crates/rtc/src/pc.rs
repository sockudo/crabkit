//! A WebRTC peer connection: a str0m `Rtc` plus LiveKit negotiation state.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use str0m::change::{SdpAnswer, SdpOffer, SdpPendingOffer};
use str0m::channel::{ChannelConfig, ChannelId, Reliability};
use str0m::config::DtlsCert;
use str0m::media::Mid;
use str0m::{Candidate, Rtc, RtcConfig};

use crate::Pid;

/// LiveKit `SignalTarget`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PcRole {
    Publisher = 0,
    Subscriber = 1,
}

/// Identifies a peer connection on the shard: participant + role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PcId(pub u64);

impl PcId {
    pub fn new(pid: Pid, role: PcRole) -> Self {
        Self(pid.0 << 1 | role as u64)
    }

    pub fn pid(self) -> Pid {
        Pid(self.0 >> 1)
    }

    pub fn role(self) -> PcRole {
        if self.0 & 1 == 0 { PcRole::Publisher } else { PcRole::Subscriber }
    }
}

/// Remote addresses learned (from unauthenticated STUN) per connection; the
/// oldest is evicted past this.
pub const MAX_REMOTE_ADDRS: usize = 8;
/// Local ICE ufrags routable per connection (current + previous, so checks
/// from before an ICE restart still land).
pub const MAX_UFRAGS: usize = 2;

pub const LABEL_RELIABLE: &str = "_reliable";
pub const LABEL_LOSSY: &str = "_lossy";
pub const LABEL_DATA_TRACK: &str = "_data_track";

/// Data channel kinds LiveKit distinguishes by label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChannelKind {
    Reliable,
    Lossy,
    DataTrack,
    Unlabeled,
}

impl ChannelKind {
    pub fn from_label(l: &str) -> Self {
        match l {
            LABEL_RELIABLE => Self::Reliable,
            LABEL_LOSSY => Self::Lossy,
            LABEL_DATA_TRACK => Self::DataTrack,
            _ => Self::Unlabeled,
        }
    }
}

/// Shared settings used to build every `Rtc` on a shard.
#[derive(Clone)]
pub struct RtcSettings {
    pub cert: DtlsCert,
    pub candidates: Vec<SocketAddr>,
    /// passive ICE-TCP candidates (RFC 6544), empty when disabled
    pub tcp_candidates: Vec<SocketAddr>,
    pub enabled_codecs: Vec<String>,
    pub ice_lite: bool,
}

pub struct Pc {
    pub rtc: Rtc,
    pub role: PcRole,
    pub ufrag: String,
    /// when str0m next wants `handle_input(Timeout)`
    pub next_timeout: Instant,
    pub connected: bool,
    pub ever_connected: bool,
    /// server-originated offer awaiting the client's answer (subscriber)
    pub pending: Option<(SdpPendingOffer, u32)>,
    pub offer_id: u32,
    /// something changed that requires a new server offer
    pub negotiation_needed: bool,
    pub ice_restart_needed: bool,
    pub channels: Vec<(ChannelId, ChannelKind)>,
    /// remote address learned from ICE (for demux cleanup)
    pub remote_addrs: Vec<SocketAddr>,
    /// every local ufrag routed to this connection (`ufrag_map` keys)
    pub ufrags: Vec<String>,
    /// publisher ssrcs learned on this connection (`ssrc_map` keys)
    pub ssrcs: Vec<u32>,
    pub negotiation_started: Option<Instant>,
    pub local_candidates: Vec<Candidate>,
    /// m-lines to stop in the next server offer
    pub pending_stops: Vec<Mid>,
    /// create LiveKit's server-side data channels in the next offer
    pub want_server_channels: bool,
    /// single-PC: a media_sections_requirement went out, awaiting the client's offer
    pub requirement_pending: bool,
    /// include `_data_track` among the server-created channels
    pub data_track: bool,
    /// reliable data queued until the channel opens (LiveKit holds ≤100 kB)
    pub pending_data: Vec<(ChannelKind, bytes::Bytes)>,
    pub pending_data_bytes: usize,
}

fn has(codecs: &[String], mime: &str) -> bool {
    codecs.iter().any(|c| c.eq_ignore_ascii_case(mime))
}

impl Pc {
    pub fn new(role: PcRole, settings: &RtcSettings, now: Instant) -> Self {
        let codecs = &settings.enabled_codecs;
        let red = has(codecs, "audio/red");
        let mut cfg = RtcConfig::new()
            .set_ice_lite(settings.ice_lite)
            .set_rtp_mode(true)
            .set_dtls_cert(settings.cert.clone())
            .set_dtls_version(str0m::config::DtlsVersion::Auto)
            .clear_codecs()
            .enable_opus(has(codecs, "audio/opus"), red)
            .enable_pcmu(has(codecs, "audio/pcmu"), false)
            .enable_pcma(has(codecs, "audio/pcma"), false)
            .enable_vp8(has(codecs, "video/vp8"))
            .enable_h264(has(codecs, "video/h264"))
            .enable_vp9(has(codecs, "video/vp9"))
            .enable_av1(has(codecs, "video/av1"))
            .enable_h265(has(codecs, "video/h265"))
            .set_stats_interval(Some(Duration::from_secs(1)));
        if role == PcRole::Subscriber {
            cfg = cfg.enable_bwe(Some(str0m::bwe::Bitrate::kbps(1_500)));
        }
        let mut rtc = cfg.build(now);
        let mut local = Vec::with_capacity(settings.candidates.len());
        for addr in &settings.candidates {
            if let Ok(c) = Candidate::host(*addr, "udp")
                && let Some(c) = rtc.add_local_candidate(c) {
                    local.push(c.clone());
                }
        }
        for addr in &settings.tcp_candidates {
            let built = Candidate::builder().tcp().host(*addr).tcptype(str0m::net::TcpType::Passive).build();
            if let Ok(c) = built
                && let Some(c) = rtc.add_local_candidate(c) {
                    local.push(c.clone());
                }
        }
        let ufrag = rtc.direct_api().local_ice_credentials().ufrag;
        Self {
            rtc,
            role,
            ufrag,
            next_timeout: now,
            connected: false,
            ever_connected: false,
            pending: None,
            offer_id: 0,
            negotiation_needed: false,
            ice_restart_needed: false,
            channels: Vec::new(),
            remote_addrs: Vec::new(),
            ufrags: Vec::new(),
            ssrcs: Vec::new(),
            negotiation_started: None,
            local_candidates: local,
            pending_stops: Vec::new(),
            want_server_channels: false,
            requirement_pending: false,
            data_track: false,
            pending_data: Vec::new(),
            pending_data_bytes: 0,
        }
    }

    /// Write to the channel of `kind`; reliable data is queued until the
    /// channel opens. Returns whether anything was written.
    pub fn send_data(&mut self, kind: ChannelKind, payload: &bytes::Bytes) -> bool {
        const MAX_PENDING: usize = 100_000;
        // A channel we created (subscriber PC) is known before its SCTP
        // stream opens, and str0m hands it out only once open: queue in both
        // cases, so a send right after connect isn't lost.
        if let Some(cid) = self.channel_for(kind)
            && let Some(mut ch) = self.rtc.channel(cid)
        {
            return ch.write(true, payload).is_ok();
        }
        if kind == ChannelKind::Reliable && self.pending_data_bytes + payload.len() <= MAX_PENDING {
            self.pending_data_bytes += payload.len();
            self.pending_data.push((kind, payload.clone()));
        }
        false
    }

    /// Flush data queued for a channel that just opened.
    pub fn flush_pending_data(&mut self, opened: ChannelKind) {
        if self.pending_data.is_empty() {
            return;
        }
        let pending = std::mem::take(&mut self.pending_data);
        self.pending_data_bytes = 0;
        for (kind, payload) in pending {
            if kind == opened {
                self.send_data(kind, &payload);
            } else {
                self.pending_data_bytes += payload.len();
                self.pending_data.push((kind, payload));
            }
        }
    }

    pub fn channel_for(&self, kind: ChannelKind) -> Option<ChannelId> {
        self.channels.iter().find(|(_, k)| *k == kind).map(|(id, _)| *id)
    }

    /// Accept a client offer (publisher PC) and produce the answer.
    pub fn accept_offer(&mut self, sdp: &str) -> Result<SdpAnswer, String> {
        let offer = SdpOffer::from_sdp_string(sdp).map_err(|e| format!("bad offer: {e}"))?;
        self.rtc.sdp_api().accept_offer(offer).map_err(|e| format!("accept offer: {e}"))
    }

    /// Accept the client's answer to our pending offer.
    pub fn accept_answer(&mut self, sdp: &str) -> Result<(), String> {
        let Some((pending, _id)) = self.pending.take() else {
            return Err("no pending offer".into());
        };
        let answer = SdpAnswer::from_sdp_string(sdp).map_err(|e| format!("bad answer: {e}"))?;
        self.rtc
            .sdp_api()
            .accept_answer(pending, answer)
            .map_err(|e| format!("accept answer: {e}"))?;
        self.negotiation_started = None;
        Ok(())
    }

    pub fn local_candidates_json(&self) -> Vec<String> {
        // Candidates are also embedded in the SDP; trickling them as well matches
        // LiveKit and serves clients that wait for an end-of-candidates signal.
        let creds = self.ufrag.as_str();
        self.local_candidates
            .iter()
            .map(|c| {
                // candidates embed the ufrag, which rotates on ICE restart
                let mut c = c.clone();
                c.set_ufrag(creds);
                let v = sonic_rs::json!({
                    "candidate": c.to_sdp_string(),
                    "sdpMid": "0",
                    "sdpMLineIndex": 0,
                    "usernameFragment": creds,
                });
                sonic_rs::to_string(&v).unwrap_or_default()
            })
            .collect()
    }

    /// Request server-side data channels (subscriber-primary participants);
    /// they ride in the first subscriber offer, in-band, like LiveKit.
    pub fn request_server_channels(&mut self) {
        self.want_server_channels = true;
        self.negotiation_needed = true;
    }

    pub fn is_offering(&self) -> bool {
        self.pending.is_some()
    }

    pub fn mid_str(mid: Mid) -> String {
        mid.to_string()
    }
}

/// Add `_reliable`, `_lossy` (and `_data_track`) to an offer in progress.
pub fn add_server_channels(api: &mut str0m::change::SdpApi<'_>, data_track: bool) -> Vec<(ChannelId, ChannelKind)> {
    let mut chans = vec![
        (
            api.add_channel_with_config(ChannelConfig {
                label: LABEL_RELIABLE.into(),
                ordered: true,
                reliability: Reliability::Reliable,
                negotiated: None,
                protocol: String::new(),
            }),
            ChannelKind::Reliable,
        ),
        (
            api.add_channel_with_config(ChannelConfig {
                label: LABEL_LOSSY.into(),
                ordered: false,
                reliability: Reliability::MaxRetransmits { retransmits: 0 },
                negotiated: None,
                protocol: String::new(),
            }),
            ChannelKind::Lossy,
        ),
    ];
    if data_track {
        chans.push((
            api.add_channel_with_config(ChannelConfig {
                label: LABEL_DATA_TRACK.into(),
                ordered: false,
                reliability: Reliability::MaxRetransmits { retransmits: 0 },
                negotiated: None,
                protocol: String::new(),
            }),
            ChannelKind::DataTrack,
        ));
    }
    chans
}

/// Remove ICE candidates from an SDP we send. Like LiveKit, candidates are
/// delivered only by trickle: a candidate arriving after the client's ICE
/// agent started triggers an immediate connectivity check, whereas
/// candidates embedded in the SDP wait for the agent's next check tick
/// (pion: 200 ms), which made every join ~200 ms slower.
pub fn strip_candidates(sdp: &str) -> String {
    let mut out = String::with_capacity(sdp.len());
    for line in sdp.split_inclusive('\n') {
        let l = line.trim_end();
        if l.starts_with("a=candidate:") || l == "a=end-of-candidates" {
            continue;
        }
        out.push_str(line);
    }
    out
}

/// m-sections the remote offered as `recvonly` (where we may send), by mid.
pub fn offered_recvonly(sdp: &str) -> Vec<(Mid, str0m::media::MediaKind)> {
    let mut out = Vec::new();
    let mut kind = None;
    let mut mid: Option<String> = None;
    let mut recvonly = false;
    let flush = |kind: Option<str0m::media::MediaKind>, mid: &Option<String>, recvonly: bool, out: &mut Vec<_>| {
        if let (Some(k), Some(m), true) = (kind, mid, recvonly) {
            out.push((Mid::from(m.as_str()), k));
        }
    };
    for line in sdp.lines() {
        let l = line.trim_end();
        if let Some(rest) = l.strip_prefix("m=") {
            flush(kind, &mid, recvonly, &mut out);
            kind = if rest.starts_with("audio") {
                Some(str0m::media::MediaKind::Audio)
            } else if rest.starts_with("video") {
                Some(str0m::media::MediaKind::Video)
            } else {
                None
            };
            mid = None;
            recvonly = false;
        } else if let Some(m) = l.strip_prefix("a=mid:") {
            mid = Some(m.to_owned());
        } else if l == "a=recvonly" {
            recvonly = true;
        }
    }
    flush(kind, &mid, recvonly, &mut out);
    out
}

/// The audio m-sections of a client offer that send media, as
/// `(mid, msid track id)` (the track id is the AddTrackRequest's cid).
pub fn offered_audio_tracks(sdp: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for section in sdp.split("\nm=").skip(1) {
        if !section.starts_with("audio") {
            continue;
        }
        let mut mid = None;
        let mut track = None;
        let mut recvonly = false;
        for l in section.lines().map(str::trim_end) {
            if let Some(m) = l.strip_prefix("a=mid:") {
                mid = Some(m);
            } else if let Some(msid) = l.strip_prefix("a=msid:") {
                track = msid.split_whitespace().nth(1).or(track);
            } else if let Some(msid) = l
                .strip_prefix("a=ssrc:")
                .and_then(|r| r.split_once(" msid:"))
                .map(|(_, m)| m)
            {
                track = track.or_else(|| msid.split_whitespace().nth(1));
            } else if l == "a=recvonly" || l == "a=inactive" {
                recvonly = true;
            }
        }
        if let (Some(mid), false) = (mid, recvonly) {
            out.push((mid.to_owned(), track.unwrap_or_default().to_owned()));
        }
    }
    out
}

/// In the audio m-sections `mids` of an answer, list RED payload types after
/// the others. libwebrtc sends RED only when it precedes the audio codec in the
/// answer, and str0m always lists it first: a track that asked for no RED
/// would get it anyway (LiveKit only prefers RED for tracks that want it).
pub fn demote_red(sdp: &str, mids: &[String]) -> String {
    let mut out = String::with_capacity(sdp.len());
    let mut sections = sdp.split_inclusive("\nm=");
    out.push_str(sections.next().unwrap_or_default());
    for section in sections {
        // `section` starts after "\nm=" (which ended the previous piece)
        let mid = section
            .lines()
            .find_map(|l| l.trim_end().strip_prefix("a=mid:"));
        let demote =
            section.starts_with("audio") && mid.is_some_and(|m| mids.iter().any(|w| w == m));
        let red_pts: Vec<&str> = if demote {
            section
                .lines()
                .filter_map(|l| l.strip_prefix("a=rtpmap:"))
                .filter_map(|r| r.split_once(' '))
                .filter(|(_, enc)| enc.get(..4).is_some_and(|e| e.eq_ignore_ascii_case("red/")))
                .map(|(pt, _)| pt)
                .collect()
        } else {
            Vec::new()
        };
        let Some((mline, rest)) = section.split_once('\n').filter(|_| !red_pts.is_empty()) else {
            out.push_str(section);
            continue;
        };
        let (mline, cr) = mline.strip_suffix('\r').map_or((mline, ""), |l| (l, "\r"));
        let mut fields: Vec<&str> = mline.split(' ').collect();
        if fields.len() > 3 {
            let (head, fmts) = fields.split_at_mut(3);
            fmts.sort_by_key(|f| red_pts.contains(f));
            fields = head.iter().chain(fmts.iter()).copied().collect();
        }
        out.push_str(&fields.join(" "));
        out.push_str(cr);
        out.push('\n');
        out.push_str(rest);
    }
    out
}

/// Rewrite `a=msid` for the given m-sections (by mid) in an SDP string.
///
/// Used in single-PC mode, where downtracks ride on m-lines the client
/// offered as recv-only: SDKs identify those tracks by msid
/// (`"<PA_sid>|<TR_sid> <TR_sid>"`), which str0m doesn't let us choose.
pub fn rewrite_msids(sdp: &str, msids: &[(String, String, String)]) -> String {
    let mut out = String::with_capacity(sdp.len() + msids.len() * 64);
    let mut current: Option<&(String, String, String)> = None;
    for line in sdp.split_inclusive('\n') {
        let l = line.trim_end_matches(['\r', '\n']);
        if l.starts_with("m=") {
            current = None;
        }
        if let Some(mid) = l.strip_prefix("a=mid:") {
            current = msids.iter().find(|(m, _, _)| m == mid);
            out.push_str(line);
            if let Some((_, stream, track)) = current {
                out.push_str("a=msid:");
                out.push_str(stream);
                out.push(' ');
                out.push_str(track);
                out.push_str("\r\n");
            }
            continue;
        }
        if let Some((_, stream, track)) = current {
            if l.starts_with("a=msid:") {
                continue;
            }
            if let Some(rest) = l.strip_prefix("a=ssrc:")
                && let Some((ssrc, attr)) = rest.split_once(' ')
                    && attr.starts_with("msid:") {
                        out.push_str(&format!("a=ssrc:{ssrc} msid:{stream} {track}\r\n"));
                        continue;
                    }
        }
        out.push_str(line);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recvonly_sections() {
        let sdp = "v=0\r\nm=audio 9 X 111\r\na=mid:0\r\na=recvonly\r\nm=video 9 X 96\r\na=mid:1\r\na=sendrecv\r\nm=video 9 X 96\r\na=mid:2\r\na=recvonly\r\nm=application 9 X\r\na=mid:3\r\n";
        let r = offered_recvonly(sdp);
        assert_eq!(r.len(), 2);
        assert_eq!(&*r[1].0, "2");
    }

    #[test]
    fn msid_rewrite() {
        let sdp = "v=0\r\nm=audio 9 UDP 111\r\na=mid:0\r\na=msid:x y\r\na=ssrc:5 msid:x y\r\nm=video 9 UDP 96\r\na=mid:1\r\na=msid:a b\r\n";
        let out = rewrite_msids(sdp, &[("0".into(), "PA_1|TR_1".into(), "TR_1".into())]);
        assert!(out.contains("a=mid:0\r\na=msid:PA_1|TR_1 TR_1\r\n"));
        assert!(out.contains("a=ssrc:5 msid:PA_1|TR_1 TR_1"));
        assert!(!out.contains("a=msid:x y"));
        assert!(out.contains("a=msid:a b"), "other sections untouched");
    }

    #[test]
    fn audio_tracks_of_an_offer() {
        let sdp = "v=0\r\nm=audio 9 X 111 63\r\na=mid:0\r\na=sendonly\r\na=msid:s mic\r\n\
                   m=audio 9 X 111\r\na=mid:1\r\na=recvonly\r\n\
                   m=video 9 X 96\r\na=mid:2\r\na=msid:s cam\r\n\
                   m=audio 9 X 111\r\na=mid:3\r\na=ssrc:7 msid:s mic2\r\n";
        assert_eq!(
            offered_audio_tracks(sdp),
            [("0".into(), "mic".into()), ("3".into(), "mic2".into())]
        );
    }

    #[test]
    fn red_demoted_only_in_listed_audio_sections() {
        let sdp = "v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 63 111\r\na=mid:0\r\na=rtpmap:111 opus/48000/2\r\na=rtpmap:63 red/48000/2\r\n\
                   m=audio 9 UDP/TLS/RTP/SAVPF 63 111 0\r\na=mid:1\r\na=rtpmap:111 opus/48000/2\r\na=rtpmap:63 RED/48000/2\r\n\
                   m=audio 9 UDP/TLS/RTP/SAVPF 63 111\r\na=mid:2\r\na=rtpmap:63 red/48000/2\r\n";
        let out = demote_red(sdp, &["0".into(), "1".into()]);
        assert_eq!(
            out,
            sdp.replacen("SAVPF 63 111\r\na=mid:0", "SAVPF 111 63\r\na=mid:0", 1)
                .replacen("SAVPF 63 111 0\r\n", "SAVPF 111 0 63\r\n", 1),
            "mid 2 is untouched, and nothing but the m= lines changes"
        );
        assert_eq!(demote_red(sdp, &[]), sdp);
    }

    /// Server-created channels are known before they open: reliable data
    /// sent in that window (e.g. a PerformRpc request right after the
    /// subscriber PC connects) must be queued, not dropped.
    #[test]
    fn reliable_data_queued_until_server_channel_opens() {
        let provider = str0m::crypto::from_feature_flags();
        let settings = RtcSettings {
            cert: provider.dtls_provider.generate_certificate().expect("cert"),
            candidates: Vec::new(),
            tcp_candidates: Vec::new(),
            enabled_codecs: vec!["audio/opus".into()],
            ice_lite: true,
        };
        let mut pc = Pc::new(PcRole::Subscriber, &settings, Instant::now());
        let mut api = pc.rtc.sdp_api();
        let chans = add_server_channels(&mut api, false);
        drop(api);
        pc.channels.extend(chans);
        assert!(pc.channel_for(ChannelKind::Reliable).is_some());

        let msg = bytes::Bytes::from_static(b"rpc-request");
        assert!(!pc.send_data(ChannelKind::Reliable, &msg));
        assert_eq!(pc.pending_data.len(), 1, "reliable data before open is queued");
        assert_eq!(pc.pending_data_bytes, msg.len());
        // lossy data before open is dropped, as in LiveKit
        assert!(!pc.send_data(ChannelKind::Lossy, &msg));
        assert_eq!(pc.pending_data.len(), 1);
    }
}
