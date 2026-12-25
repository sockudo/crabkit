//! Server configuration.
//!
//! The schema follows livekit-server's `config.yaml` (same keys, same defaults)
//! so existing deployments can switch binaries without touching their config.
//! Unknown keys are ignored, like LiveKit's non-strict mode. crabkit-specific
//! knobs live under the `crabkit:` section.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::time::Duration;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

mod duration;
pub mod generated;

pub use duration::{format_duration, parse_duration};

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("yaml: {0}")]
    Yaml(#[from] serde_saphyr::Error),
    #[error("toml: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Invalid(String),
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct Config {
    pub port: u16,
    pub bind_addresses: Vec<String>,
    pub prometheus_port: u16,
    pub rtc: RtcConfig,
    pub redis: RedisConfig,
    pub room: RoomConfig,
    pub turn: TurnConfig,
    pub webhook: WebhookConfig,
    pub key_file: String,
    pub keys: BTreeMap<String, String>,
    pub region: String,
    pub log_level: String,
    pub logging: LoggingConfig,
    pub limit: LimitConfig,
    pub development: bool,
    pub video: VideoConfig,
    pub audio: AudioConfig,
    pub enable_data_tracks: bool,
    pub enable_participant_data_blob: bool,
    pub ingress: IngressConfig,
    pub psrpc: PsrpcConfig,
    pub signal_relay: SignalRelayConfig,
    pub node_stats: NodeStatsConfig,
    pub crabkit: CrabkitConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            port: 7880,
            bind_addresses: Vec::new(),
            prometheus_port: 0,
            rtc: RtcConfig::default(),
            redis: RedisConfig::default(),
            room: RoomConfig::default(),
            turn: TurnConfig::default(),
            webhook: WebhookConfig::default(),
            key_file: String::new(),
            keys: BTreeMap::new(),
            region: String::new(),
            log_level: String::new(),
            logging: LoggingConfig::default(),
            limit: LimitConfig::default(),
            development: false,
            video: VideoConfig::default(),
            audio: AudioConfig::default(),
            enable_data_tracks: true,
            enable_participant_data_blob: false,
            ingress: IngressConfig::default(),
            psrpc: PsrpcConfig::default(),
            signal_relay: SignalRelayConfig::default(),
            node_stats: NodeStatsConfig::default(),
            crabkit: CrabkitConfig::default(),
        }
    }
}

/// `rtc:` section (includes mediatransportutil's inlined `RTCConfig`).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct RtcConfig {
    pub udp_port: PortRange,
    pub tcp_port: u16,
    pub port_range_start: u16,
    pub port_range_end: u16,
    pub node_ip: NodeIp,
    pub stun_servers: Vec<String>,
    pub use_external_ip: bool,
    pub use_ice_lite: bool,
    /// advertise only ICE-TCP candidates (testing / UDP-hostile networks)
    pub force_tcp: bool,
    pub interfaces: FilterList,
    pub ips: FilterList,
    pub enable_loopback_candidate: bool,
    pub use_mdns: bool,
    pub turn_servers: Vec<TurnServer>,
    pub packet_buffer_size: u32,
    pub packet_buffer_size_video: u32,
    pub packet_buffer_size_audio: u32,
    pub pli_throttle: PliThrottle,
    pub congestion_control: CongestionControl,
    pub allow_tcp_fallback: Option<bool>,
    pub reconnect_on_publication_error: Option<bool>,
    pub reconnect_on_subscription_error: Option<bool>,
    pub reconnect_on_data_channel_error: Option<bool>,
    pub data_channel_max_buffered_amount: u64,
}

impl Default for RtcConfig {
    fn default() -> Self {
        Self {
            udp_port: PortRange::default(),
            tcp_port: 7881,
            port_range_start: 0,
            port_range_end: 0,
            node_ip: NodeIp::default(),
            stun_servers: Vec::new(),
            use_external_ip: false,
            use_ice_lite: false,
            force_tcp: false,
            interfaces: FilterList::default(),
            ips: FilterList::default(),
            enable_loopback_candidate: false,
            use_mdns: false,
            turn_servers: Vec::new(),
            packet_buffer_size: 500,
            packet_buffer_size_video: 500,
            packet_buffer_size_audio: 200,
            pli_throttle: PliThrottle::default(),
            congestion_control: CongestionControl::default(),
            allow_tcp_fallback: None,
            reconnect_on_publication_error: None,
            reconnect_on_subscription_error: None,
            reconnect_on_data_channel_error: None,
            data_channel_max_buffered_amount: 0,
        }
    }
}

/// `udp_port: 7882` or `udp_port: "7882-7892"`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PortRange {
    pub start: u16,
    pub end: u16,
}

impl PortRange {
    pub fn is_set(&self) -> bool {
        self.start != 0
    }

    pub fn parse(s: &str) -> Result<Self, String> {
        let s = s.trim();
        if s.is_empty() {
            return Ok(Self::default());
        }
        let p = |v: &str| v.trim().parse::<u16>().map_err(|e| format!("invalid port {v}: {e}"));
        match s.split_once('-') {
            Some((a, b)) => {
                let (start, end) = (p(a)?, p(b)?);
                if end <= start {
                    return Err(format!("end port {end} must be greater than start port {start}"));
                }
                Ok(Self { start, end })
            }
            None => {
                let v = p(s)?;
                Ok(Self { start: v, end: v })
            }
        }
    }
}

impl Serialize for PortRange {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        if !self.is_set() {
            s.serialize_str("")
        } else if self.start == self.end {
            s.serialize_str(&self.start.to_string())
        } else {
            s.serialize_str(&format!("{}-{}", self.start, self.end))
        }
    }
}

impl<'de> Deserialize<'de> for PortRange {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = scalar_string(d)?;
        PortRange::parse(&s).map_err(serde::de::Error::custom)
    }
}

/// `node_ip: "1.2.3.4"` or `"1.2.3.4,::1"`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NodeIp {
    pub v4: Option<IpAddr>,
    pub v6: Option<IpAddr>,
}

impl NodeIp {
    pub fn parse(s: &str) -> Result<Self, String> {
        let mut out = Self::default();
        for part in s.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let ip: IpAddr = part.parse().map_err(|_| format!("invalid ip {part}"))?;
            let slot = if ip.is_ipv4() { &mut out.v4 } else { &mut out.v6 };
            if slot.replace(ip).is_some() {
                return Err(format!("multiple addresses of the same family in {s}"));
            }
        }
        Ok(out)
    }
}

impl Serialize for NodeIp {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let parts: Vec<String> = self.v4.iter().chain(self.v6.iter()).map(ToString::to_string).collect();
        s.serialize_str(&parts.join(","))
    }
}

impl<'de> Deserialize<'de> for NodeIp {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = scalar_string(d)?;
        NodeIp::parse(&s).map_err(serde::de::Error::custom)
    }
}

/// Accepts a YAML string or number and yields its text.
fn scalar_string<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Scalar {
        S(String),
        U(u64),
    }
    Ok(match Scalar::deserialize(d)? {
        Scalar::S(s) => s,
        Scalar::U(u) => u.to_string(),
    })
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct FilterList {
    pub includes: Vec<String>,
    pub excludes: Vec<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct TurnServer {
    pub host: String,
    pub port: u16,
    pub protocol: String,
    pub username: String,
    pub credential: String,
    pub secret: String,
    pub ttl: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct PliThrottle {
    #[serde(deserialize_with = "duration::de", serialize_with = "duration::ser")]
    pub low_quality: Duration,
    #[serde(deserialize_with = "duration::de", serialize_with = "duration::ser")]
    pub mid_quality: Duration,
    #[serde(deserialize_with = "duration::de", serialize_with = "duration::ser")]
    pub high_quality: Duration,
}

impl Default for PliThrottle {
    fn default() -> Self {
        // sfu.DefaultPLIThrottleConfig
        Self {
            low_quality: Duration::from_millis(500),
            mid_quality: Duration::from_secs(1),
            high_quality: Duration::from_secs(1),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct CongestionControl {
    pub enabled: bool,
    pub allow_pause: bool,
    pub use_send_side_bwe: bool,
}

impl Default for CongestionControl {
    fn default() -> Self {
        Self { enabled: true, allow_pause: false, use_send_side_bwe: false }
    }
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct RedisConfig {
    pub address: String,
    pub username: String,
    pub password: String,
    pub db: u32,
    pub use_tls: bool,
    pub tls: RedisTls,
    pub sentinel_username: String,
    pub sentinel_password: String,
    pub sentinel_master_name: String,
    pub sentinel_addresses: Vec<String>,
    pub cluster_addresses: Vec<String>,
}

/// LiveKit redis.tls settings. Certificate and private key paths refer to PEM files.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct RedisTls {
    pub enabled: bool,
    pub insecure: bool,
    pub server_name: String,
    pub ca_cert_file: String,
    pub client_cert_file: String,
    pub client_key_file: String,
}

impl RedisConfig {
    pub fn is_configured(&self) -> bool {
        !self.address.is_empty()
            || !self.sentinel_addresses.is_empty()
            || !self.cluster_addresses.is_empty()
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct RoomConfig {
    pub auto_create: bool,
    pub enabled_codecs: Vec<CodecSpec>,
    pub max_participants: u32,
    /// seconds
    pub empty_timeout: u32,
    /// seconds
    pub departure_timeout: u32,
    pub enable_remote_unmute: bool,
    pub playout_delay: PlayoutDelay,
    pub sync_streams: bool,
    pub max_metadata_size: u32,
    pub max_room_name_length: usize,
    pub max_participant_identity_length: usize,
}

impl Default for RoomConfig {
    fn default() -> Self {
        let codecs = [
            "audio/PCMU",
            "audio/PCMA",
            "audio/opus",
            "audio/red",
            "video/VP8",
            "video/H264",
            "video/VP9",
            "video/AV1",
            "video/H265",
            "video/rtx",
        ];
        Self {
            auto_create: true,
            enabled_codecs: codecs
                .iter()
                .map(|m| CodecSpec { mime: (*m).into(), fmtp_line: String::new() })
                .collect(),
            max_participants: 0,
            empty_timeout: 5 * 60,
            departure_timeout: 20,
            enable_remote_unmute: false,
            playout_delay: PlayoutDelay::default(),
            sync_streams: false,
            max_metadata_size: 0,
            max_room_name_length: 0,
            max_participant_identity_length: 0,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct CodecSpec {
    pub mime: String,
    pub fmtp_line: String,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct PlayoutDelay {
    pub enabled: bool,
    pub min: u32,
    pub max: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct TurnConfig {
    pub enabled: bool,
    pub domain: String,
    pub cert_file: String,
    pub key_file: String,
    pub tls_port: u16,
    pub udp_port: u16,
    pub relay_range_start: u16,
    pub relay_range_end: u16,
    pub external_tls: bool,
    pub bind_addresses: Vec<String>,
    pub ttl_seconds: u32,
}

impl Default for TurnConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            domain: String::new(),
            cert_file: String::new(),
            key_file: String::new(),
            tls_port: 0,
            udp_port: 0,
            relay_range_start: 0,
            relay_range_end: 0,
            external_tls: false,
            bind_addresses: vec!["0.0.0.0".into()],
            ttl_seconds: 0,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct WebhookConfig {
    pub urls: Vec<String>,
    pub api_key: String,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct LoggingConfig {
    pub level: String,
    pub json: bool,
    pub pion_level: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct LimitConfig {
    pub num_tracks: i32,
    pub bytes_per_sec: f32,
    pub subscription_limit_video: i32,
    pub subscription_limit_audio: i32,
    pub max_metadata_size: u32,
    pub max_attributes_size: u32,
    pub max_room_name_length: usize,
    pub max_participant_identity_length: usize,
    pub max_participant_name_length: usize,
    pub signal_message_size_limit: usize,
    pub max_api_request_body_size: usize,
    pub max_data_track_custom_encoding_length: usize,
    pub max_data_blob_key_length: usize,
    pub max_data_blobs_size: u32,
}

impl Default for LimitConfig {
    fn default() -> Self {
        Self {
            num_tracks: 0,
            bytes_per_sec: 0.0,
            subscription_limit_video: 0,
            subscription_limit_audio: 0,
            max_metadata_size: 512 * 1024,
            max_attributes_size: 64 * 1024,
            max_room_name_length: 256,
            max_participant_identity_length: 256,
            max_participant_name_length: 256,
            signal_message_size_limit: 2 << 20,
            max_api_request_body_size: 10 << 20,
            max_data_track_custom_encoding_length: 32,
            max_data_blob_key_length: 256,
            max_data_blobs_size: 64_000,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct VideoConfig {
    #[serde(deserialize_with = "duration::de", serialize_with = "duration::ser")]
    pub dynacast_pause_delay: Duration,
}

impl Default for VideoConfig {
    fn default() -> Self {
        Self { dynacast_pause_delay: Duration::from_secs(5) }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct AudioConfig {
    /// dBov threshold (0..127, lower is louder) for active speaker detection
    pub active_level: u8,
    /// percentile of packets above level to be considered speaking
    pub min_percentile: u8,
    /// ms between speaker updates
    pub update_interval: u32,
    pub smooth_intervals: u32,
}

impl Default for AudioConfig {
    fn default() -> Self {
        // sfu.DefaultAudioConfig
        Self { active_level: 35, min_percentile: 40, update_interval: 400, smooth_intervals: 2 }
    }
}

/// `ingress:` section (URLs handed out for RTMP/WHIP ingresses).
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct IngressConfig {
    pub rtmp_base_url: String,
    pub whip_base_url: String,
    /// allow `udp://` URL-pull ingresses (trusted deployments only)
    pub enable_udp_url_pull: bool,
}

/// `psrpc:` section (LiveKit `rpc.PSRPCConfig`).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct PsrpcConfig {
    pub max_attempts: u32,
    #[serde(deserialize_with = "duration::de", serialize_with = "duration::ser")]
    pub timeout: Duration,
    #[serde(deserialize_with = "duration::de", serialize_with = "duration::ser")]
    pub backoff: Duration,
    pub buffer_size: u32,
    pub compression: PsrpcCompression,
}

impl Default for PsrpcConfig {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            timeout: Duration::from_secs(3),
            backoff: Duration::from_secs(2),
            buffer_size: 1000,
            compression: PsrpcCompression::default(),
        }
    }
}

/// `signal_relay:` section: signalling relayed to/from livekit-server nodes
/// (LiveKit `SignalRelayConfig`).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct SignalRelayConfig {
    #[serde(deserialize_with = "duration::de", serialize_with = "duration::ser")]
    pub retry_timeout: Duration,
    #[serde(deserialize_with = "duration::de", serialize_with = "duration::ser")]
    pub min_retry_interval: Duration,
    #[serde(deserialize_with = "duration::de", serialize_with = "duration::ser")]
    pub max_retry_interval: Duration,
    pub stream_buffer_size: u32,
    pub connect_attempts: u32,
}

impl Default for SignalRelayConfig {
    fn default() -> Self {
        Self {
            retry_timeout: Duration::from_millis(7500),
            min_retry_interval: Duration::from_millis(500),
            max_retry_interval: Duration::from_secs(4),
            stream_buffer_size: 1000,
            connect_attempts: 3,
        }
    }
}

/// `node_stats:` section (LiveKit `NodeStatsConfig`): how often the node
/// reports itself to the cluster and over which windows rates are computed.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct NodeStatsConfig {
    #[serde(deserialize_with = "duration::de", serialize_with = "duration::ser")]
    pub stats_update_interval: Duration,
    #[serde(deserialize_with = "duration::de_vec", serialize_with = "duration::ser_vec")]
    pub stats_rate_measurement_intervals: Vec<Duration>,
    #[serde(deserialize_with = "duration::de", serialize_with = "duration::ser")]
    pub stats_max_delay: Duration,
}

impl Default for NodeStatsConfig {
    fn default() -> Self {
        Self {
            stats_update_interval: Duration::from_secs(2),
            stats_rate_measurement_intervals: vec![Duration::from_secs(10)],
            stats_max_delay: Duration::from_secs(30),
        }
    }
}

/// psrpc message compression (`quality: 0` disables it).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct PsrpcCompression {
    pub quality: u32,
    pub threshold: usize,
    pub max_decompressed_size: usize,
}

impl Default for PsrpcCompression {
    fn default() -> Self {
        Self { quality: 0, threshold: 1024, max_decompressed_size: 0 }
    }
}

/// crabkit-only settings.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct CrabkitConfig {
    /// Number of shard threads (one per core). 0 = all available cores.
    pub threads: usize,
    /// Pin each shard to a CPU core.
    pub pin_threads: Option<bool>,
    /// Subscribers of one room served by the room's own core before new
    /// subscriber sessions are spread across the least-loaded cores.
    pub fanout_threshold: usize,
    /// How requests reach a room on another crabkit node.
    pub cluster_forwarding: ClusterForwarding,
    /// `host:port` other crabkit nodes connect to for direct forwarding
    /// (empty = the bind address or node IP, and `port`).
    pub advertise_address: String,
    /// Open TCP connections (HTTP/WebSocket, ICE-TCP, TURN-TLS) one shard
    /// accepts before refusing new ones. 0 = derived from the file
    /// descriptor limit (90% of it, split across shards).
    pub max_connections_per_shard: usize,
    /// Open TCP connections from one IP address, per shard. 0 = unlimited.
    /// Clients behind carrier-grade NAT share addresses, so keep it generous.
    pub max_connections_per_ip: usize,
    /// Keep-alive HTTP connections idle longer than this are closed.
    #[serde(deserialize_with = "duration::de", serialize_with = "duration::ser")]
    pub http_idle_timeout: Duration,
    /// A request's head and body must arrive within this (slowloris guard).
    #[serde(deserialize_with = "duration::de", serialize_with = "duration::ser")]
    pub http_request_timeout: Duration,
    /// Longest graceful drain on the first SIGTERM before rooms are closed
    /// (0 = wait for every participant to leave). Keep it below the
    /// orchestrator's grace period (Kubernetes `terminationGracePeriodSeconds`).
    #[serde(deserialize_with = "duration::de", serialize_with = "duration::ser")]
    pub max_drain_time: Duration,
    /// A node whose heartbeat is older than this is dead and its rooms are
    /// reassigned (at least 3 heartbeat intervals).
    #[serde(deserialize_with = "duration::de", serialize_with = "duration::ser")]
    pub node_dead_after: Duration,
    /// New rooms are not placed on nodes above this CPU load (0..1; 0 = no limit).
    pub node_cpu_limit: f32,
    /// Redis layout for cluster state: `livekit` (shared with livekit-server
    /// nodes) or `native` (crabkit-only, scales across Redis Cluster shards).
    pub cluster_keyspace: ClusterKeyspace,
}

/// Where cluster state lives in Redis.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ClusterKeyspace {
    /// livekit-server's keys (`nodes`, `room_node_map`, `rooms`): crabkit and
    /// livekit-server nodes can share the cluster.
    #[default]
    Livekit,
    /// crabkit-only keys: per-room ownership, node leases, sampled placement,
    /// node-addressed RPC and sharded pub/sub. Every node of the cluster must
    /// use it, and no livekit-server node may join.
    Native,
}

/// Forwarding between crabkit nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ClusterForwarding {
    /// Splice WebSockets and forward Twirp calls straight to the owner's
    /// HTTP port; fall back to psrpc while that port cannot be reached.
    #[default]
    Direct,
    /// Always go through Redis (psrpc), like livekit-server: nodes only
    /// need to reach Redis, not each other.
    Psrpc,
}

impl Default for CrabkitConfig {
    fn default() -> Self {
        Self {
            threads: 0,
            pin_threads: None,
            fanout_threshold: 16,
            cluster_forwarding: ClusterForwarding::Direct,
            advertise_address: String::new(),
            max_connections_per_shard: 0,
            max_connections_per_ip: 0,
            http_idle_timeout: Duration::from_secs(120),
            http_request_timeout: Duration::from_secs(30),
            max_drain_time: Duration::ZERO,
            node_dead_after: Duration::from_secs(10),
            node_cpu_limit: 0.9,
            cluster_keyspace: ClusterKeyspace::Livekit,
        }
    }
}

/// Config file syntax.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigFormat {
    Yaml,
    Toml,
}

impl ConfigFormat {
    /// `.toml` files are TOML, other files YAML. A body without a path
    /// (`--config-body`, `LIVEKIT_CONFIG`) is TOML if its first line has the
    /// shape of TOML (a `[table]` header or `key = value`) and it parses as
    /// TOML; anything else is YAML.
    pub fn detect(body: &str, path: Option<&str>) -> Self {
        if let Some(p) = path {
            let toml = p.rsplit('.').next().is_some_and(|e| e.eq_ignore_ascii_case("toml"));
            return if toml { Self::Toml } else { Self::Yaml };
        }
        let first = body.lines().map(str::trim).find(|l| !l.is_empty() && !l.starts_with('#'));
        let tomlish = first.is_some_and(|l| {
            (l.starts_with('[') && l.ends_with(']') && !l.contains(','))
                || l.split_once('=').is_some_and(|(k, _)| {
                    let k = k.trim().trim_matches('"');
                    !k.is_empty() && k.chars().all(|c| c.is_ascii_alphanumeric() || "_-.".contains(c))
                })
        });
        if tomlish && toml::from_str::<toml::Table>(body).is_ok() { Self::Toml } else { Self::Yaml }
    }
}

impl Config {
    pub fn from_yaml(body: &str) -> Result<Self, ConfigError> {
        if body.trim().is_empty() {
            return Ok(Self::default());
        }
        Ok(serde_saphyr::from_str(body)?)
    }

    pub fn from_toml(body: &str) -> Result<Self, ConfigError> {
        if body.trim().is_empty() {
            return Ok(Self::default());
        }
        Ok(toml::from_str(body)?)
    }

    /// Parse a config in either format. `path` (if any) decides by its
    /// extension (`.toml`; anything else is YAML, as for livekit-server);
    /// without one, the body's shape decides (see [`ConfigFormat::detect`]).
    pub fn parse(body: &str, path: Option<&str>) -> Result<Self, ConfigError> {
        match ConfigFormat::detect(body, path) {
            ConfigFormat::Toml => Self::from_toml(body),
            ConfigFormat::Yaml => Self::from_yaml(body),
        }
    }

    /// Dev mode as in `livekit-server --dev`.
    pub fn apply_dev_mode(&mut self) {
        self.development = true;
        if self.keys.is_empty() {
            self.keys.insert("devkey".into(), "secret".into());
        }
        if self.bind_addresses.is_empty() {
            self.bind_addresses = vec!["127.0.0.1".into(), "::1".into()];
        }
        if self.log_level.is_empty() && self.logging.level.is_empty() {
            self.logging.level = "debug".into();
        }
        if !self.rtc.udp_port.is_set() && self.rtc.port_range_start == 0 {
            self.rtc.udp_port = PortRange { start: 7882, end: 7882 };
        }
        self.rtc.enable_loopback_candidate = true;
    }

    /// Parse `LIVEKIT_KEYS`-style `"key1: secret1\nkey2: secret2"` (also `,`-separated).
    pub fn parse_keys(s: &str) -> Result<BTreeMap<String, String>, ConfigError> {
        let mut out = BTreeMap::new();
        for line in s.split(['\n', ',']).map(str::trim).filter(|l| !l.is_empty()) {
            let (k, v) = line
                .split_once(':')
                .ok_or_else(|| ConfigError::Invalid(format!("invalid key line: {line}")))?;
            out.insert(k.trim().to_owned(), v.trim().to_owned());
        }
        Ok(out)
    }

    pub fn validate(&mut self) -> Result<(), ConfigError> {
        if !self.key_file.is_empty() {
            let body = std::fs::read_to_string(&self.key_file)?;
            let keys: BTreeMap<String, String> = match ConfigFormat::detect(&body, Some(&self.key_file)) {
                ConfigFormat::Toml => toml::from_str(&body)?,
                ConfigFormat::Yaml => serde_saphyr::from_str(&body)?,
            };
            self.keys.extend(keys);
        }
        if self.keys.is_empty() {
            return Err(ConfigError::Invalid(
                "one of key_file or keys must be provided".into(),
            ));
        }
        for (k, v) in &self.keys {
            if v.len() < 32 && !self.development {
                tracing_free_warn(&format!(
                    "secret for key {k} is shorter than 32 bytes; this is insecure"
                ));
            }
        }
        if self.rtc.port_range_start != 0 && self.rtc.port_range_end <= self.rtc.port_range_start {
            return Err(ConfigError::Invalid("rtc.port_range_end must be > port_range_start".into()));
        }
        // a node must miss several heartbeats before others take its rooms
        let min_dead = self.node_stats.stats_update_interval.max(Duration::from_millis(500)) * 3;
        if self.crabkit.node_dead_after < min_dead {
            tracing_free_warn(&format!(
                "crabkit.node_dead_after is below 3 heartbeat intervals; using {}s",
                min_dead.as_secs_f32()
            ));
            self.crabkit.node_dead_after = min_dead;
        }
        if !(0.0..=1.0).contains(&self.crabkit.node_cpu_limit) {
            return Err(ConfigError::Invalid("crabkit.node_cpu_limit must be between 0 and 1".into()));
        }
        Ok(())
    }

    pub fn effective_log_level(&self) -> &str {
        if !self.logging.level.is_empty() {
            &self.logging.level
        } else if !self.log_level.is_empty() {
            &self.log_level
        } else {
            "info"
        }
    }
}

fn tracing_free_warn(msg: &str) {
    eprintln!("WARN config: {msg}");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_livekit_sample() {
        let y = r#"
port: 7880
rtc:
  udp_port: 7882
  tcp_port: 7881
  use_external_ip: false
  node_ip: "10.0.0.1"
  port_range_start: 50000
  port_range_end: 60000
redis:
  address: localhost:6379
keys:
  APIabc: supersecret
room:
  empty_timeout: 300
  enabled_codecs:
    - mime: audio/opus
    - mime: video/vp8
video:
  dynacast_pause_delay: 2s
webhook:
  api_key: APIabc
  urls: [ "http://localhost:9000" ]
unknown_section:
  foo: bar
"#;
        let c = Config::from_yaml(y).unwrap();
        assert_eq!(c.rtc.udp_port, PortRange { start: 7882, end: 7882 });
        assert_eq!(c.rtc.node_ip.v4, Some("10.0.0.1".parse().unwrap()));
        assert_eq!(c.room.enabled_codecs.len(), 2);
        assert_eq!(c.room.departure_timeout, 20, "defaults kept for missing keys");
        assert_eq!(c.video.dynacast_pause_delay, Duration::from_secs(2));
        assert_eq!(c.keys["APIabc"], "supersecret");
        assert!(c.redis.is_configured());
    }

    #[test]
    fn port_range_string() {
        assert_eq!(PortRange::parse("7882-7892").unwrap(), PortRange { start: 7882, end: 7892 });
        assert!(PortRange::parse("10-5").is_err());
    }

    #[test]
    fn keys_env() {
        let k = Config::parse_keys("a: b\nc: d").unwrap();
        assert_eq!(k.len(), 2);
    }
}

#[cfg(test)]
mod io_config_tests {
    use super::*;

    #[test]
    fn ingress_and_psrpc_sections() {
        let c = Config::from_yaml(
            "redis: {address: \"127.0.0.1:6379\"}\ningress:\n  rtmp_base_url: rtmp://127.0.0.1:1935/x\n  whip_base_url: http://h/w\npsrpc:\n  timeout: 5s\n  compression: {quality: 3}\n",
        )
        .unwrap();
        assert_eq!(c.ingress.rtmp_base_url, "rtmp://127.0.0.1:1935/x");
        assert_eq!(c.ingress.whip_base_url, "http://h/w");
        assert_eq!(c.psrpc.timeout, Duration::from_secs(5));
        assert_eq!(c.psrpc.compression.quality, 3);
        assert_eq!(c.psrpc.max_attempts, 3);
    }
}

#[cfg(test)]
mod toml_tests {
    use super::*;

    const YAML: &str = r#"
port: 7880
prometheus_port: 6789
log_level: info
region: eu-west
keys:
  APIkey1: secret-of-at-least-thirty-two-chars-1
rtc:
  udp_port: 7882
  tcp_port: 7881
  node_ip: 10.0.0.5
  use_external_ip: false
redis:
  address: redis:6379
  cluster_addresses: [a:6379, b:6379]
room:
  empty_timeout: 300
  enabled_codecs:
    - mime: audio/opus
    - mime: video/vp8
webhook:
  api_key: APIkey1
  urls: [https://example.com/hook]
node_stats:
  stats_update_interval: 2s
  stats_rate_measurement_intervals: [10s, 1m]
logging:
  json: true
crabkit:
  threads: 8
  max_drain_time: 30m
  node_cpu_limit: 0.8
  cluster_keyspace: native
  cluster_forwarding: psrpc
"#;

    const TOML: &str = r#"
port = 7880
prometheus_port = 6789
log_level = "info"
region = "eu-west"

[keys]
APIkey1 = "secret-of-at-least-thirty-two-chars-1"

[rtc]
udp_port = 7882
tcp_port = 7881
node_ip = "10.0.0.5"
use_external_ip = false

[redis]
address = "redis:6379"
cluster_addresses = ["a:6379", "b:6379"]

[room]
empty_timeout = 300
enabled_codecs = [{ mime = "audio/opus" }, { mime = "video/vp8" }]

[webhook]
api_key = "APIkey1"
urls = ["https://example.com/hook"]

[node_stats]
stats_update_interval = "2s"
stats_rate_measurement_intervals = ["10s", "1m"]

[logging]
json = true

[crabkit]
threads = 8
max_drain_time = "30m"
node_cpu_limit = 0.8
cluster_keyspace = "native"
cluster_forwarding = "psrpc"
"#;

    #[test]
    fn toml_and_yaml_give_the_same_config() {
        let y = Config::from_yaml(YAML).unwrap();
        let t = Config::from_toml(TOML).unwrap();
        // every field, compared through its serialized form
        assert_eq!(sonic_rs::to_string(&y).unwrap(), sonic_rs::to_string(&t).unwrap());
        assert_eq!(t.crabkit.max_drain_time, Duration::from_secs(1800));
        assert_eq!(t.crabkit.cluster_keyspace, ClusterKeyspace::Native);
        assert_eq!(t.redis.cluster_addresses.len(), 2);
    }

    #[test]
    fn detects_the_format() {
        assert_eq!(ConfigFormat::detect(TOML, None), ConfigFormat::Toml);
        assert_eq!(ConfigFormat::detect(YAML, None), ConfigFormat::Yaml);
        assert_eq!(ConfigFormat::detect("port: 7880", None), ConfigFormat::Yaml);
        assert_eq!(ConfigFormat::detect("# comment\nport = 7880", None), ConfigFormat::Toml);
        // YAML flow sequence and a YAML value containing '=' stay YAML
        assert_eq!(ConfigFormat::detect("[a, b]", None), ConfigFormat::Yaml);
        assert_eq!(ConfigFormat::detect("key_file: a=b.yaml", None), ConfigFormat::Yaml);
        assert_eq!(ConfigFormat::detect("", Some("livekit.toml")), ConfigFormat::Toml);
        assert_eq!(ConfigFormat::detect("port = 1", Some("livekit.yaml")), ConfigFormat::Yaml);
        let c = Config::parse(TOML, None).unwrap();
        assert_eq!(c.port, 7880);
    }

    #[test]
    fn toml_errors_are_reported() {
        let e = Config::from_toml("port = \"not a number\"").unwrap_err();
        assert!(e.to_string().starts_with("toml:"), "{e}");
    }
}
