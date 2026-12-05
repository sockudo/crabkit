//! Multi-node clustering over Redis.
//!
//! Keys follow livekit-server's layout so existing tooling keeps working:
//! - `nodes`: node id → `livekit.Node` (heartbeat every 2 s; >10 s stale = dead)
//! - `room_node_map`: room → owning node id (claimed with `HSETNX`)
//! - `rooms`: room → `livekit.Room` (cluster-wide ListRooms)
//! - `crabkit_node_addrs`: node id → `ip:port` for intra-cluster forwarding
//!
//! A request that reaches a node not owning the room is forwarded to the
//! owner: WebSocket signaling as a raw L4 byte splice (no per-message work),
//! Twirp as a single forwarded HTTP request. While the owner's HTTP port
//! cannot be reached (or with `crabkit.cluster_forwarding: psrpc`), and for
//! livekit-server owners, the same requests go over psrpc instead
//! ([`crate::relay`], [`crate::nodes`]). Media flows directly between the
//! client and the owner via the owner's ICE candidates.

use std::rc::Rc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use compio::BufResult;
use compio::io::{AsyncReadExt, AsyncWriteExt};
use compio::net::TcpStream;
use crabkit_http::{Request, Response};
use crabkit_proto as pb;

use crate::ctx::ShardState;

const HEARTBEAT_MIN: Duration = Duration::from_millis(500);
/// direct forwarding: connect timeout, and how long a failed address is
/// skipped (psrpc meanwhile)
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
const UNREACHABLE_FOR: Duration = Duration::from_secs(10);
/// How long a forwarded Twirp/WHIP call may take end to end.
const PROXY_TIMEOUT: Duration = Duration::from_secs(30);
/// How long the node list read for placement is reused (per shard).
const NODE_CACHE_FOR: Duration = Duration::from_secs(1);
/// Nodes dead this long are removed from `nodes` and `crabkit_node_addrs`
/// (crashed pods would otherwise pile up there forever).
const PRUNE_DEAD_AFTER_S: i64 = 15 * 60;
/// Set on forwarded requests so the owner serves them locally (no loops).
/// Its value is a token derived from the cluster's API secrets, so a client
/// cannot set it to skip routing and split a room across nodes.
pub const FORWARDED: &str = "x-crabkit-forwarded";

static FORWARD_TOKEN: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// Derive the forwarding token (every node of a cluster shares its API keys).
pub fn init_forward_token(secrets: &std::collections::HashMap<String, String>) {
    use aws_lc_rs::hmac;
    let mut keys: Vec<_> = secrets.iter().collect();
    keys.sort();
    let mut material = Vec::new();
    for (k, s) in keys {
        material.extend_from_slice(k.as_bytes());
        material.push(0);
        material.extend_from_slice(s.as_bytes());
        material.push(0);
    }
    let key = hmac::Key::new(hmac::HMAC_SHA256, &material);
    let tag = hmac::sign(&key, b"crabkit cluster forwarding v1");
    let hex: String = tag.as_ref().iter().map(|b| format!("{b:02x}")).collect();
    let _ = FORWARD_TOKEN.set(hex);
}

fn forward_token() -> &'static str {
    FORWARD_TOKEN.get().map_or("", String::as_str)
}

/// Whether `req` was forwarded by another node of this cluster.
pub fn is_forwarded(req: &Request) -> bool {
    let token = forward_token();
    !token.is_empty()
        && req.header(FORWARDED).is_some_and(|v| {
            // constant-time compare
            v.len() == token.len() && v.bytes().zip(token.bytes()).fold(0u8, |acc, (a, b)| acc | (a ^ b)) == 0
        })
}


pub enum Route {
    Local,
    /// a crabkit node, connected to directly
    Remote(TcpStream),
    /// a livekit-server node (psrpc only) with this id
    Peer(String),
    NotFound,
    /// Redis cannot be reached and the room is not hosted here: serving it
    /// locally could split it across nodes, so the client should retry
    Unavailable,
}

fn unix_s() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs() as i64)
}

pub fn redis_options(cfg: &crabkit_config::RedisConfig) -> crabkit_redis::Options {
    crabkit_redis::Options {
        address: cfg.address.clone(),
        username: cfg.username.clone(),
        password: cfg.password.clone(),
        db: cfg.db,
        cluster_addresses: cfg.cluster_addresses.clone(),
        sentinel_master_name: cfg.sentinel_master_name.clone(),
        sentinel_addresses: cfg.sentinel_addresses.clone(),
        sentinel_username: String::new(),
        sentinel_password: String::new(),
    }
}

fn dead_after_s(st: &ShardState) -> i64 {
    st.svc.config.crabkit.node_dead_after.as_secs().max(3) as i64
}

async fn alive_node(st: &ShardState, redis: &crabkit_redis::Client, id: &str) -> Option<pb::Node> {
    let node = st.svc.keyspace.node(redis, id).await.ok()??;
    let fresh = node.stats.as_ref().is_some_and(|s| unix_s() - s.updated_at <= dead_after_s(st));
    fresh.then_some(node)
}

/// Placement among candidate nodes: drop nodes that are draining, dead or
/// over the CPU limit, prefer this node's region, then pick the less loaded
/// of two random candidates ("power of two choices"). Always choosing the
/// single least-loaded node would send every new room to a freshly started
/// node until its next heartbeat, which happens on every rolling deploy.
fn choose_node(
    nodes: &[(String, pb::Node)],
    me: &str,
    region: &str,
    cpu_limit: f32,
    now: i64,
    dead_after: i64,
) -> Option<String> {
    let live: Vec<(&str, &pb::NodeStats, &str)> = nodes
        .iter()
        .filter(|(_, n)| n.state == pb::NodeState::Serving as i32)
        .filter_map(|(id, n)| Some((id.as_str(), n.stats.as_ref()?, n.region.as_str())))
        .filter(|(_, s, _)| now - s.updated_at <= dead_after)
        .collect();
    let under: Vec<_> = live.iter().filter(|(_, s, _)| cpu_limit <= 0.0 || s.cpu_load < cpu_limit).copied().collect();
    // every node is busy: still place the room (on the least loaded) rather than fail it
    let pool = if under.is_empty() { live } else { under };
    let local: Vec<_> = pool.iter().filter(|(_, _, r)| !region.is_empty() && *r == region).copied().collect();
    let pool = if local.is_empty() { pool } else { local };
    let load = |s: &pb::NodeStats| (s.num_clients, s.num_rooms);
    match pool.len() {
        0 => None,
        1 => Some(pool[0].0.to_owned()),
        n => {
            let a = fastrand::usize(..n);
            let b = (a + 1 + fastrand::usize(..n - 1)) % n;
            let (x, y) = (pool[a], pool[b]);
            let pick = match load(x.1).cmp(&load(y.1)) {
                std::cmp::Ordering::Less => x,
                std::cmp::Ordering::Greater => y,
                std::cmp::Ordering::Equal if y.0 == me => y,
                std::cmp::Ordering::Equal => x,
            };
            Some(pick.0.to_owned())
        }
    }
}

impl ShardState {
    /// Where `room` lives. With `create`, an unowned room (or one owned by a
    /// dead node) is claimed for the least-loaded live node.
    pub async fn route_room(self: &Rc<Self>, room: &str, create: bool) -> Route {
        self.route_room_on(room, create, "").await
    }

    /// [`route_room`](Self::route_room), placing a new room on `node` if it
    /// is given and alive (CreateRoom's `node_id`).
    pub async fn route_room_on(self: &Rc<Self>, room: &str, create: bool, node: &str) -> Route {
        let Some(redis) = &self.redis else { return Route::Local };
        let me = &self.svc.node_id;
        for _ in 0..3 {
            let ks = self.svc.keyspace;
            let owner = match ks.room_owner(redis, room).await {
                Ok(o) => o,
                Err(e) => return self.redis_down(room, &e).await,
            };
            match owner {
                Some(id) if &id == me => return Route::Local,
                Some(id) => {
                    if alive_node(self, redis, &id).await.is_some() {
                        return self.route_to(redis, id, room).await;
                    }
                    // owner is dead: take the room over
                    if !create {
                        return Route::NotFound;
                    }
                    let target = self.placement(redis, node).await;
                    match ks.take_over_room(redis, room, &id, &target).await {
                        Ok(true) => {
                            tracing::warn!(room, dead = %id, new = %target, "room owner is dead; reassigned");
                            if &target == me {
                                return Route::Local;
                            }
                            return self.route_to(redis, target, room).await;
                        }
                        Ok(false) => continue, // another node took it over first: re-read
                        Err(e) => return self.redis_down(room, &e).await,
                    }
                }
                None if !create => return Route::NotFound,
                None => {
                    let target = self.placement(redis, node).await;
                    match ks.claim_room(redis, room, &target).await {
                        Ok(true) if &target == me => return Route::Local,
                        Ok(true) => return self.route_to(redis, target, room).await,
                        Ok(false) => continue, // lost the race: re-read the winner
                        Err(e) => return self.redis_down(room, &e).await,
                    }
                }
            }
        }
        // ownership kept changing under us
        Route::Unavailable
    }

    /// Route to `node`, which owns `room` and is not this node.
    async fn route_to(&self, redis: &crabkit_redis::Client, node: String, room: &str) -> Route {
        match self.svc.keyspace.node_addr(redis, &node).await {
            Ok(Some(addr)) => self.direct_or_psrpc(node, &addr).await,
            Ok(None) => Route::Peer(node),
            Err(e) => self.redis_down(room, &e).await,
        }
    }

    /// Redis failed mid-routing: keep serving a room this node already
    /// hosts, refuse anything else (it may live on another node).
    async fn redis_down(&self, room: &str, e: &crabkit_redis::Error) -> Route {
        let shard = self.shard_for(room);
        let name = room.to_owned();
        let local = if shard == self.id {
            self.shard.engine.borrow().room_exists(&name)
        } else {
            let (tx, rx) = crossfire::oneshot::oneshot::<bool>();
            let msg = crate::ctx::ShardMsg::Exec(Box::new(move |st: &Rc<ShardState>| {
                tx.send(st.shard.engine.borrow().room_exists(&name));
            }));
            match self.mesh.send(shard, msg) {
                Ok(()) => rx.recv_async().await.unwrap_or(false),
                Err(_) => false,
            }
        };
        // once this node has been cut off longer than `node_dead_after`,
        // others may have taken its rooms over: stop growing the local copy
        let cut_off = unix_s() - self.svc.last_heartbeat.load(std::sync::atomic::Ordering::Acquire) > dead_after_s(self);
        if local && cut_off {
            tracing::warn!("redis unavailable past node_dead_after, refusing local room {room}: {e}");
            Route::Unavailable
        } else if local {
            tracing::warn!("redis unavailable, serving local room {room}: {e}");
            Route::Local
        } else {
            tracing::warn!("redis unavailable, refusing room {room}: {e}");
            Route::Unavailable
        }
    }

    /// Where a new room goes: `node` if given and alive (CreateRoom's
    /// `node_id`), else [`choose_node`] over the live nodes.
    async fn placement(&self, redis: &crabkit_redis::Client, node: &str) -> String {
        if !node.is_empty() && alive_node(self, redis, node).await.is_some() {
            return node.to_owned();
        }
        self.pick_node(redis).await
    }

    /// A crabkit owner: its HTTP port directly, or psrpc (configured, or
    /// while the port cannot be reached, so a cluster whose nodes only
    /// share Redis still works, as livekit-server's does).
    async fn direct_or_psrpc(&self, node: String, addr: &[u8]) -> Route {
        if self.svc.config.crabkit.cluster_forwarding == crabkit_config::ClusterForwarding::Psrpc {
            return Route::Peer(node);
        }
        let addr = String::from_utf8_lossy(addr).into_owned();
        let now = Instant::now();
        if self.nodes.unreachable.borrow().get(&addr).is_some_and(|until| *until > now) {
            return Route::Peer(node);
        }
        match compio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&addr)).await {
            Ok(Ok(s)) => {
                self.nodes.unreachable.borrow_mut().remove(&addr);
                Route::Remote(s)
            }
            res => {
                let err = match res {
                    Ok(Err(e)) => e.to_string(),
                    _ => "connect timed out".to_owned(),
                };
                let first = self.nodes.unreachable.borrow_mut().insert(addr.clone(), now + UNREACHABLE_FOR).is_none();
                if first {
                    tracing::warn!(%node, %addr, "node unreachable ({err}); forwarding over psrpc");
                }
                Route::Peer(node)
            }
        }
    }

    /// The node that owns `room` (None = this one or no cluster); an unowned
    /// room, or one on a dead node, is claimed for this node.
    pub async fn room_owner_or_claim(&self, room: &str) -> Option<String> {
        let redis = self.redis.as_ref()?;
        let me = &self.svc.node_id;
        for _ in 0..3 {
            let ks = self.svc.keyspace;
            match ks.room_owner(redis, room).await {
                Ok(Some(id)) => {
                    if &id == me {
                        return None;
                    }
                    if alive_node(self, redis, &id).await.is_some() {
                        return Some(id);
                    }
                    match ks.take_over_room(redis, room, &id, me).await {
                        Ok(true) => return None,
                        _ => continue,
                    }
                }
                Ok(None) => match ks.claim_room(redis, room, me).await {
                    Ok(true) | Err(_) => return None,
                    Ok(false) => continue,
                },
                Err(_) => return None,
            }
        }
        None
    }

    /// A crabkit node's address for direct connections.
    pub async fn node_addr(&self, node: &str) -> Option<String> {
        let v = self.svc.keyspace.node_addr(self.redis.as_ref()?, node).await.ok()??;
        Some(String::from_utf8_lossy(&v).into_owned())
    }

    /// A live node for a new room (see [`choose_node`]); this node if none.
    async fn pick_node(&self, redis: &crabkit_redis::Client) -> String {
        let me = self.svc.node_id.clone();
        let Some(nodes) = self.node_list(redis).await else { return me };
        let cfg = &self.svc.config;
        // nodes over their LiveKit limits take no new rooms
        let nodes: Vec<_> = nodes
            .into_iter()
            .filter(|(_, n)| n.stats.as_ref().is_none_or(|s| !crate::limits::node_limits_reached(&cfg.limit, s)))
            .collect();
        let picked = choose_node(&nodes, &me, &cfg.region, cfg.crabkit.node_cpu_limit, unix_s(), dead_after_s(self));
        let Some(id) = picked else { return me };
        // count the room against the chosen node until its next heartbeat,
        // so a burst of creations spreads instead of piling onto one node
        if let Some((_, (_, list))) = self.nodes.cache.borrow_mut().as_mut()
            && let Some((_, n)) = list.iter_mut().find(|(i, _)| *i == id)
            && let Some(s) = n.stats.as_mut()
        {
            s.num_rooms += 1;
            s.num_clients += 1;
        }
        id
    }

    /// The `nodes` hash, decoded, reused for [`NODE_CACHE_FOR`]: one
    /// HGETALL per shard per second instead of one per room created.
    async fn node_list(&self, redis: &crabkit_redis::Client) -> Option<Vec<(String, pb::Node)>> {
        if let Some((at, (_, list))) = self.nodes.cache.borrow().as_ref()
            && at.elapsed() < NODE_CACHE_FOR
        {
            return Some(list.clone());
        }
        let list = self.svc.keyspace.candidates(redis, &self.svc.config.region).await.ok()?;
        *self.nodes.cache.borrow_mut() = Some((Instant::now(), (unix_s(), list.clone())));
        Some(list)
    }

    /// Publish room state / ownership changes (from engine events).
    pub fn cluster_event(self: &Rc<Self>, ev: crabkit_rtc::ServiceEvent) {
        let Some(redis) = self.redis.clone() else { return };
        let me = self.svc.node_id.clone();
        let ks = self.svc.keyspace;
        compio::runtime::spawn(async move {
            match ev {
                crabkit_rtc::ServiceEvent::RoomUpsert(room) => {
                    // rooms created locally (e.g. single-node path) are ours
                    let _ = ks.put_room(&redis, &room, &me).await;
                }
                crabkit_rtc::ServiceEvent::RoomClosed(name) | crabkit_rtc::ServiceEvent::RoomEvicted(name) => {
                    // atomic: a node that took the room over keeps it
                    let _ = ks.release_room(&redis, &name, &me).await;
                }
                _ => {}
            }
        })
        .detach();
    }

    /// Cluster-wide room listing from the `rooms` hash.
    pub async fn cluster_rooms(&self, names: &[String]) -> Option<Vec<pb::Room>> {
        let redis = self.redis.as_ref()?;
        self.svc.keyspace.rooms(redis, names).await.ok()
    }
}

/// System load for `NodeStats` (livekit `hwstats`: CPU over the last
/// interval, load averages, memory).
#[derive(Default)]
struct SysStats {
    /// (busy, total) jiffies at the previous sample
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    last_cpu: Option<(u64, u64)>,
}

#[cfg(target_os = "linux")]
impl SysStats {
    fn cpu_load(&mut self) -> f32 {
        let Ok(stat) = std::fs::read_to_string("/proc/stat") else { return 0.0 };
        let Some(line) = stat.lines().next().and_then(|l| l.strip_prefix("cpu ")) else { return 0.0 };
        let v: Vec<u64> = line.split_whitespace().filter_map(|x| x.parse().ok()).collect();
        if v.len() < 4 {
            return 0.0;
        }
        let total: u64 = v.iter().take(8).sum();
        let idle = v[3] + v.get(4).copied().unwrap_or(0);
        let busy = total - idle;
        let load = match self.last_cpu {
            Some((b, t)) if total > t => (busy.saturating_sub(b)) as f32 / (total - t) as f32,
            _ => 0.0,
        };
        self.last_cpu = Some((busy, total));
        load.clamp(0.0, 1.0)
    }

    /// Online CPUs of the machine (this thread is pinned to one core, so
    /// its affinity mask says nothing).
    fn num_cpus() -> u32 {
        let online = std::fs::read_to_string("/sys/devices/system/cpu/online").unwrap_or_default();
        let n: u32 = online
            .trim()
            .split(',')
            .filter_map(|r| match r.split_once('-') {
                Some((a, b)) => Some(b.parse::<u32>().ok()? - a.parse::<u32>().ok()? + 1),
                None => r.parse::<u32>().ok().map(|_| 1),
            })
            .sum();
        if n > 0 { n } else { std::thread::available_parallelism().map_or(1, |n| n.get() as u32) }
    }

    fn load_avg() -> [f32; 3] {
        let s = std::fs::read_to_string("/proc/loadavg").unwrap_or_default();
        let mut it = s.split_whitespace().map(|x| x.parse::<f32>().unwrap_or(0.0));
        [it.next().unwrap_or(0.0), it.next().unwrap_or(0.0), it.next().unwrap_or(0.0)]
    }

    /// (used, total) bytes
    fn memory() -> (u64, u64) {
        let s = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
        let kb = |key: &str| {
            s.lines()
                .find_map(|l| l.strip_prefix(key))
                .and_then(|r| r.trim().trim_end_matches("kB").trim().parse::<u64>().ok())
                .map_or(0, |v| v * 1024)
        };
        let (total, avail) = (kb("MemTotal:"), kb("MemAvailable:"));
        (total.saturating_sub(avail), total)
    }
}

/// No host stats source on other targets: zeros, and the CPU count the
/// standard library reports.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
impl SysStats {
    fn cpu_load(&mut self) -> f32 {
        0.0
    }

    fn num_cpus() -> u32 {
        std::thread::available_parallelism().map_or(1, |n| n.get() as u32)
    }

    fn load_avg() -> [f32; 3] {
        [0.0; 3]
    }

    /// (used, total) bytes
    fn memory() -> (u64, u64) {
        (0, 0)
    }
}

/// macOS has no procfs: the same figures from Mach host statistics, sysctl
/// and getloadavg.
#[cfg(target_os = "macos")]
impl SysStats {
    /// The host port, looked up once: every `mach_host_self` call adds a
    /// reference to the send right. Declared here because libc deprecates its
    /// binding in favour of the mach2 crate.
    fn host() -> libc::host_t {
        unsafe extern "C" {
            fn mach_host_self() -> libc::mach_port_t;
        }
        static HOST: std::sync::OnceLock<libc::host_t> = std::sync::OnceLock::new();
        // SAFETY: mach_host_self has no preconditions and returns a port name
        *HOST.get_or_init(|| unsafe { mach_host_self() })
    }

    fn cpu_load(&mut self) -> f32 {
        // SAFETY: host_cpu_load_info is plain data, valid when zeroed
        let mut info: libc::host_cpu_load_info = unsafe { std::mem::zeroed() };
        let mut count = libc::HOST_CPU_LOAD_INFO_COUNT;
        // SAFETY: `info` has room for `count` integers, the size the
        // HOST_CPU_LOAD_INFO flavor writes; `count` is a valid in/out pointer.
        let r = unsafe { libc::host_statistics(Self::host(), libc::HOST_CPU_LOAD_INFO, (&raw mut info).cast(), &mut count) };
        if r != libc::KERN_SUCCESS {
            return 0.0;
        }
        let ticks = |state: libc::c_int| u64::from(info.cpu_ticks[state as usize]);
        let idle = ticks(libc::CPU_STATE_IDLE);
        let total = ticks(libc::CPU_STATE_USER) + ticks(libc::CPU_STATE_SYSTEM) + ticks(libc::CPU_STATE_NICE) + idle;
        let busy = total - idle;
        let load = match self.last_cpu {
            Some((b, t)) if total > t => (busy.saturating_sub(b)) as f32 / (total - t) as f32,
            _ => 0.0,
        };
        self.last_cpu = Some((busy, total));
        load.clamp(0.0, 1.0)
    }

    /// CPUs of the machine (shards are not pinned on macOS).
    fn num_cpus() -> u32 {
        std::thread::available_parallelism().map_or(1, |n| n.get() as u32)
    }

    fn load_avg() -> [f32; 3] {
        let mut l = [0f64; 3];
        // SAFETY: `l` has room for the 3 samples requested
        let n = unsafe { libc::getloadavg(l.as_mut_ptr(), 3) };
        if n < 3 {
            return [0.0; 3];
        }
        [l[0] as f32, l[1] as f32, l[2] as f32]
    }

    /// (used, total) bytes; available = free + inactive pages, like
    /// MemAvailable on Linux counts reclaimable page cache
    fn memory() -> (u64, u64) {
        let mut total: u64 = 0;
        let mut len = size_of::<u64>();
        // SAFETY: NUL-terminated name; `total` has room for `len` bytes, the
        // 64-bit integer hw.memsize is; no new value is written.
        let r = unsafe { libc::sysctlbyname(c"hw.memsize".as_ptr(), (&raw mut total).cast(), &mut len, std::ptr::null_mut(), 0) };
        if r != 0 {
            return (0, 0);
        }
        // SAFETY: vm_statistics64 is plain data, valid when zeroed
        let mut vm: libc::vm_statistics64 = unsafe { std::mem::zeroed() };
        let mut count = libc::HOST_VM_INFO64_COUNT;
        // SAFETY: `vm` has room for `count` integers (HOST_VM_INFO64_COUNT is
        // its size in integer_t units); `count` is a valid in/out pointer.
        let r = unsafe { libc::host_statistics64(Self::host(), libc::HOST_VM_INFO64, (&raw mut vm).cast(), &mut count) };
        // SAFETY: sysconf has no preconditions
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if r != libc::KERN_SUCCESS || page <= 0 {
            return (0, total);
        }
        // copies out of the packed struct (no references taken)
        let (free, inactive) = (vm.free_count, vm.inactive_count);
        let avail = (u64::from(free) + u64::from(inactive)) * page as u64;
        (total.saturating_sub(avail), total)
    }
}

fn per_sec(earlier: u64, later: u64, elapsed: i64) -> f32 {
    later.saturating_sub(earlier) as f32 / elapsed as f32
}

/// livekit `getNodeStatsRate`: rates over `history` (oldest first), CPU and
/// memory weighted by time.
fn stats_rate(history: &[&pb::NodeStats]) -> Option<pb::NodeStatsRate> {
    let (first, last) = (history.first()?, history.last()?);
    let elapsed = last.updated_at - first.updated_at;
    if elapsed <= 0 {
        return None;
    }
    let (mut cpu, mut used, mut total, mut load) = (0f32, 0f32, 0f32, 0f32);
    for w in history.windows(2) {
        let span = (w[1].updated_at - w[0].updated_at) as f32;
        if span <= 0.0 {
            continue;
        }
        cpu += w[1].cpu_load * span;
        used += w[1].memory_used as f32 * span;
        total += w[1].memory_total as f32 * span;
        if w[1].memory_total > 0 {
            load += w[1].memory_used as f32 / w[1].memory_total as f32 * span;
        }
    }
    let e = elapsed as f32;
    Some(pb::NodeStatsRate {
        started_at: first.updated_at,
        ended_at: last.updated_at,
        duration: elapsed,
        bytes_in: per_sec(first.bytes_in, last.bytes_in, elapsed),
        bytes_out: per_sec(first.bytes_out, last.bytes_out, elapsed),
        packets_in: per_sec(first.packets_in, last.packets_in, elapsed),
        packets_out: per_sec(first.packets_out, last.packets_out, elapsed),
        sys_packets_out: per_sec(u64::from(first.sys_packets_out), u64::from(last.sys_packets_out), elapsed),
        sys_packets_dropped: per_sec(u64::from(first.sys_packets_dropped), u64::from(last.sys_packets_dropped), elapsed),
        cpu_load: cpu / e,
        memory_load: load / e,
        memory_used: used / e,
        memory_total: total / e,
        ..Default::default()
    })
}

/// Heartbeat this node into `nodes` (runs on shard 0).
pub async fn heartbeat(st: Rc<ShardState>, advertise: String) {
    let Some(redis) = st.redis.clone() else { return };
    let started = unix_s();
    let num_cpus = SysStats::num_cpus();
    let ip = advertise.rsplit_once(':').map(|(h, _)| h.trim_matches(['[', ']']).to_owned()).unwrap_or_default();
    let mut sys = SysStats::default();
    let ns = st.svc.config.node_stats.clone();
    let keep = ns.stats_rate_measurement_intervals.iter().max().copied().unwrap_or_default().max(ns.stats_max_delay);
    let mut history: std::collections::VecDeque<pb::NodeStats> = Default::default();
    loop {
        if st.svc.stopping.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        let stats = st.exec_all(|e, _| e.stats()).await;
        let (load, mem) = (SysStats::load_avg(), SysStats::memory());
        let node = pb::Node {
            id: st.svc.node_id.clone(),
            ip: ip.clone(),
            num_cpus,
            stats: Some(pb::NodeStats {
                started_at: started,
                updated_at: unix_s(),
                num_rooms: stats.iter().map(|s| s.rooms as i32).sum(),
                num_clients: stats.iter().map(|s| s.participants as i32).sum(),
                num_tracks_in: stats.iter().map(|s| s.tracks as i32).sum(),
                num_tracks_out: stats.iter().map(|s| s.downtracks as i32).sum(),
                num_cpus,
                cpu_load: sys.cpu_load(),
                load_avg_last1min: load[0],
                load_avg_last5min: load[1],
                load_avg_last15min: load[2],
                memory_used: mem.0,
                memory_total: mem.1,
                bytes_in: stats.iter().map(|s| s.udp_rx_bytes).sum(),
                bytes_out: stats.iter().map(|s| s.udp_sent_bytes).sum(),
                packets_in: stats.iter().map(|s| s.udp_rx_packets).sum(),
                packets_out: stats.iter().map(|s| s.udp_sent_packets).sum(),
                // livekit reads these from the qdisc; here: the media sockets' sends
                sys_packets_out: stats.iter().map(|s| s.udp_sent_packets as u32).sum(),
                sys_packets_dropped: stats.iter().map(|s| s.udp_dropped as u32).sum(),
                ..Default::default()
            }),
            r#type: pb::NodeType::Server as i32,
            state: if st.svc.draining.load(std::sync::atomic::Ordering::Acquire) {
                pb::NodeState::ShuttingDown
            } else {
                pb::NodeState::Serving
            } as i32,
            region: st.svc.config.region.clone(),
        };
        let mut node = node;
        if let Some(cur) = node.stats.as_mut() {
            // rate windows over the previous reports (livekit `GetNodeStats`)
            for iv in &ns.stats_rate_measurement_intervals {
                let iv = iv.as_secs() as i64;
                if let Some(idx) = history.iter().rposition(|p| cur.updated_at - p.updated_at >= iv) {
                    let window: Vec<&pb::NodeStats> = history.iter().skip(idx).chain(std::iter::once(&*cur)).collect();
                    if let Some(rate) = stats_rate(&window) {
                        cur.rates.push(rate);
                    }
                }
            }
            let mut plain = cur.clone();
            plain.rates.clear();
            history.push_back(plain);
            while history.front().is_some_and(|p| cur.updated_at - p.updated_at > keep.as_secs() as i64 + 2) {
                history.pop_front();
            }
        }
        // the lease outlives a few missed heartbeats; liveness itself is
        // judged by `updated_at` against `node_dead_after`
        let lease = st.svc.config.crabkit.node_dead_after.max(Duration::from_secs(10)) * 3;
        match st.svc.keyspace.heartbeat(&redis, &node, &advertise, lease).await {
            Ok(()) => {
                let prev = st.svc.last_heartbeat.swap(unix_s(), std::sync::atomic::Ordering::AcqRel);
                // other nodes saw no heartbeat for longer than `node_dead_after`
                // and may have taken rooms over: give those up
                if prev != 0 && unix_s() - prev > dead_after_s(&st) {
                    tracing::warn!(gap_s = unix_s() - prev, "heartbeat resumed after a gap; reconciling room ownership");
                    reconcile_rooms(&st, &redis).await;
                }
            }
            Err(e) => tracing::warn!("node heartbeat failed: {e}"),
        }
        // about once a minute (jittered across nodes): forget long-dead nodes
        if fastrand::u32(..30) == 0
            && let Err(e) = st.svc.keyspace.prune(&redis, PRUNE_DEAD_AFTER_S).await
        {
            tracing::debug!("pruning dead nodes: {e}");
        }
        compio::time::sleep(ns.stats_update_interval.max(HEARTBEAT_MIN)).await;
    }
}

/// After this node was cut off: for each local room, keep it if this node
/// still owns it (re-claiming it if it was released meanwhile), evict it if
/// another node owns it now. One room has one live copy again.
async fn reconcile_rooms(st: &Rc<ShardState>, redis: &crabkit_redis::Client) {
    let me = st.svc.node_id.clone();
    let ks = st.svc.keyspace;
    let names: Vec<String> = st.exec_all(|e, _| e.room_names()).await.into_iter().flatten().collect();
    let mut evicted = 0usize;
    for name in names {
        let owner = match ks.room_owner(redis, &name).await {
            Ok(None) => match ks.claim_room(redis, &name, &me).await {
                Ok(true) => continue,
                Ok(false) => ks.room_owner(redis, &name).await.ok().flatten(),
                Err(_) => return, // Redis gone again: try on the next gap
            },
            Ok(o) => o,
            Err(_) => return,
        };
        match owner {
            Some(id) if id != me => {
                tracing::warn!(room = %name, owner = %id, "room was taken over while this node was cut off; evicting the local copy");
                let n = name.clone();
                if st.exec(st.shard_for(&name), move |e, now| e.evict_room(&n, now)).await == Some(true) {
                    evicted += 1;
                }
            }
            _ => {}
        }
    }
    if evicted > 0 {
        EVICTED_ROOMS.fetch_add(evicted as u64, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Rooms given up by [`reconcile_rooms`] (metric).
pub static EVICTED_ROOMS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Remove this node from the cluster registry (shutdown).
pub async fn unregister(st: &ShardState) {
    if let Some(redis) = &st.redis {
        let _ = st.svc.keyspace.unregister(redis, &st.svc.node_id, &st.svc.config.region).await;
    }
}

/// Serialize a request head for forwarding (marked as forwarded).
fn request_head(req: &Request, body_len: Option<usize>) -> Vec<u8> {
    let method = match req.method {
        crabkit_http::Method::Get => "GET",
        crabkit_http::Method::Post => "POST",
        crabkit_http::Method::Put => "PUT",
        crabkit_http::Method::Delete => "DELETE",
        crabkit_http::Method::Head => "HEAD",
        crabkit_http::Method::Options => "OPTIONS",
        crabkit_http::Method::Patch => "PATCH",
        crabkit_http::Method::Other => "GET",
    };
    let mut out = Vec::with_capacity(512);
    out.extend_from_slice(method.as_bytes());
    out.push(b' ');
    out.extend_from_slice(req.path.as_bytes());
    if !req.query.is_empty() {
        out.push(b'?');
        out.extend_from_slice(req.query.as_bytes());
    }
    out.extend_from_slice(b" HTTP/1.1\r\n");
    for (k, v) in &req.headers {
        if body_len.is_some() && (k == "content-length" || k == "transfer-encoding" || k == "connection") {
            continue;
        }
        if k.eq_ignore_ascii_case(FORWARDED) {
            continue;
        }
        out.extend_from_slice(k.as_bytes());
        out.extend_from_slice(b": ");
        out.extend_from_slice(v.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    if let Some(n) = body_len {
        out.extend_from_slice(format!("content-length: {n}\r\nconnection: close\r\n").as_bytes());
    }
    out.extend_from_slice(FORWARDED.as_bytes());
    out.extend_from_slice(b": ");
    out.extend_from_slice(forward_token().as_bytes());
    out.extend_from_slice(b"\r\n\r\n");
    out
}

/// Forward a WebSocket upgrade to the owner and splice both directions.
pub async fn proxy_ws(client: TcpStream, leftover: Vec<u8>, req: &Request, upstream: TcpStream) {
    let _ = upstream.set_nodelay(true);
    let mut head = request_head(req, None);
    head.extend_from_slice(&leftover);
    let mut up = &upstream;
    if up.write_all(head).await.0.is_err() {
        return;
    }
    let a = splice(client.clone(), upstream.clone());
    let b = splice(upstream, client);
    let _ = futures_util::future::join(a, b).await;
}

async fn splice(from: TcpStream, to: TcpStream) {
    let mut buf = Vec::with_capacity(16 * 1024);
    let (mut r, mut w) = (&from, &to);
    loop {
        buf.clear();
        let BufResult(res, b) = r.append(buf).await;
        buf = b;
        match res {
            Ok(n) if n > 0 => {}
            _ => break,
        }
        let BufResult(res, b) = w.write_all(buf).await;
        buf = b;
        if res.is_err() {
            break;
        }
    }
    let _ = compio::io::AsyncWrite::shutdown(&mut w).await;
}

/// Forward one HTTP request (Twirp) to the owner and return its response.
pub async fn proxy_http(req: &Request, stream: TcpStream) -> Response {
    match compio::time::timeout(PROXY_TIMEOUT, proxy_http_inner(req, stream)).await {
        Ok(r) => r,
        Err(_) => Response::text(504, "room node timed out"),
    }
}

async fn proxy_http_inner(req: &Request, stream: TcpStream) -> Response {
    let fail = || Response::text(503, "room node unavailable");
    let mut out = request_head(req, Some(req.body.len()));
    out.extend_from_slice(&req.body);
    let mut s = &stream;
    if s.write_all(out).await.0.is_err() {
        return fail();
    }
    // read until close (we sent `connection: close`)
    let mut buf = Vec::with_capacity(8 * 1024);
    loop {
        buf.reserve(8 * 1024);
        let BufResult(res, b) = s.append(buf).await;
        buf = b;
        match res {
            Ok(n) if n > 0 => {}
            _ => break,
        }
    }
    let mut headers = [httparse::EMPTY_HEADER; 32];
    let mut parsed = httparse::Response::new(&mut headers);
    let Ok(httparse::Status::Complete(head)) = parsed.parse(&buf) else { return fail() };
    let mut resp = Response::new(parsed.code.unwrap_or(502));
    // the end-to-end headers crabkit's handlers set (WHIP: Location, ETag,
    // Link; CORS)
    const KEEP: [&str; 9] = [
        "content-type",
        "location",
        "etag",
        "link",
        "access-control-allow-origin",
        "access-control-allow-headers",
        "access-control-allow-methods",
        "access-control-expose-headers",
        "access-control-max-age",
    ];
    for h in parsed.headers.iter() {
        if let Some(name) = KEEP.iter().find(|k| h.name.eq_ignore_ascii_case(k)) {
            resp = resp.header(name, String::from_utf8_lossy(h.value).into_owned());
        }
    }
    resp.body(buf[head..].to_vec())
}

#[cfg(test)]
mod placement_tests {
    use super::*;

    fn node(id: &str, region: &str, clients: i32, cpu: f32, state: pb::NodeState, updated: i64) -> (String, pb::Node) {
        let stats = pb::NodeStats { num_clients: clients, cpu_load: cpu, updated_at: updated, ..Default::default() };
        (id.to_owned(), pb::Node { id: id.into(), region: region.into(), state: state as i32, stats: Some(stats), ..Default::default() })
    }

    #[test]
    fn skips_dead_draining_and_busy_nodes() {
        let now = 1000;
        let nodes = vec![
            node("dead", "", 0, 0.1, pb::NodeState::Serving, now - 60),
            node("drain", "", 0, 0.1, pb::NodeState::ShuttingDown, now),
            node("busy", "", 0, 0.95, pb::NodeState::Serving, now),
            node("ok", "", 500, 0.5, pb::NodeState::Serving, now),
        ];
        for _ in 0..50 {
            assert_eq!(choose_node(&nodes, "me", "", 0.9, now, 10).as_deref(), Some("ok"));
        }
        // every live node over the limit: still place on one rather than fail
        let all_busy = vec![node("busy", "", 0, 0.95, pb::NodeState::Serving, now)];
        assert_eq!(choose_node(&all_busy, "me", "", 0.9, now, 10).as_deref(), Some("busy"));
        assert_eq!(choose_node(&[], "me", "", 0.9, now, 10), None);
    }

    #[test]
    fn prefers_own_region_and_spreads_load() {
        let now = 1000;
        let nodes = vec![
            node("eu1", "eu", 10, 0.1, pb::NodeState::Serving, now),
            node("eu2", "eu", 20, 0.1, pb::NodeState::Serving, now),
            node("us1", "us", 0, 0.1, pb::NodeState::Serving, now),
        ];
        let mut picks = std::collections::HashMap::new();
        for _ in 0..200 {
            *picks.entry(choose_node(&nodes, "me", "eu", 0.9, now, 10).unwrap()).or_insert(0) += 1;
        }
        assert!(!picks.contains_key("us1"), "{picks:?}");
        // two choices among two nodes always compares both: the lighter wins
        assert_eq!(picks.get("eu1"), Some(&200), "{picks:?}");
    }
}
