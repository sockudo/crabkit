//! Admission control for TCP connections (HTTP/WebSocket, ICE-TCP, TURN).
//!
//! Each shard counts the connections it holds, in total and per client IP.
//! Past a limit a new connection is closed right after `accept`, before any
//! buffer is allocated for it, so a flood of idle sockets cannot use up the
//! process's file descriptors and take signaling down for everyone.

use std::cell::{Cell, RefCell};
use std::net::IpAddr;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};

use rustc_hash::FxHashMap;

/// Connections refused by any shard (exported as a metric).
pub static REFUSED: AtomicU64 = AtomicU64::new(0);
/// TCP connections open on this node, all shards.
pub static OPEN: AtomicU64 = AtomicU64::new(0);

/// Per-shard connection counters.
pub struct ConnLimiter {
    max_total: usize,
    max_per_ip: usize,
    open: Cell<usize>,
    per_ip: RefCell<FxHashMap<IpAddr, u32>>,
}

/// Held for the life of a connection; releases its slot on drop.
pub struct ConnGuard {
    limiter: Rc<ConnLimiter>,
    ip: IpAddr,
}

impl ConnLimiter {
    pub fn new(max_total: usize, max_per_ip: usize) -> Rc<Self> {
        Rc::new(Self { max_total, max_per_ip, open: Cell::new(0), per_ip: RefCell::default() })
    }

    /// A slot for a connection from `ip`, or `None` when over a limit.
    pub fn admit(self: &Rc<Self>, ip: IpAddr) -> Option<ConnGuard> {
        if self.max_total != 0 && self.open.get() >= self.max_total {
            REFUSED.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        if self.max_per_ip != 0 {
            let mut per_ip = self.per_ip.borrow_mut();
            let n = per_ip.entry(ip).or_default();
            if *n as usize >= self.max_per_ip {
                REFUSED.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            *n += 1;
        }
        self.open.set(self.open.get() + 1);
        OPEN.fetch_add(1, Ordering::Relaxed);
        Some(ConnGuard { limiter: self.clone(), ip })
    }

    pub fn open(&self) -> usize {
        self.open.get()
    }
}

impl Drop for ConnGuard {
    fn drop(&mut self) {
        let l = &self.limiter;
        l.open.set(l.open.get().saturating_sub(1));
        OPEN.fetch_sub(1, Ordering::Relaxed);
        if l.max_per_ip != 0 {
            let mut per_ip = l.per_ip.borrow_mut();
            if let Some(n) = per_ip.get_mut(&self.ip) {
                *n -= 1;
                if *n == 0 {
                    per_ip.remove(&self.ip);
                }
            }
        }
    }
}

/// LiveKit `selector.LimitsReached`: a node at `limit.num_tracks` (tracks
/// in + out) or `limit.bytes_per_sec` (in + out) takes no more participants.
pub fn limits_reached(limit: &crabkit_config::LimitConfig, tracks: u64, bytes_per_sec: u64) -> bool {
    (limit.num_tracks > 0 && limit.num_tracks as u64 <= tracks)
        || (limit.bytes_per_sec > 0.0 && f64::from(limit.bytes_per_sec) <= bytes_per_sec as f64)
}

/// [`limits_reached`] for a node's published stats (its first rate window,
/// as livekit-server uses).
pub fn node_limits_reached(limit: &crabkit_config::LimitConfig, stats: &crabkit_proto::NodeStats) -> bool {
    let rate = stats.rates.first().map_or(0.0, |r| f64::from(r.bytes_in + r.bytes_out));
    limits_reached(limit, (stats.num_tracks_in + stats.num_tracks_out).max(0) as u64, rate as u64)
}

impl crate::ctx::ShardState {
    /// Whether this node is over its configured limits.
    pub fn over_limits(&self) -> bool {
        let svc = &self.svc;
        limits_reached(
            &svc.config.limit,
            svc.load_tracks.load(Ordering::Relaxed),
            svc.load_bytes_per_sec.load(Ordering::Relaxed),
        )
    }
}

/// Sample this node's track count and media byte rate (shard 0), whether or
/// not it is part of a cluster.
pub async fn sample_load(st: Rc<crate::ctx::ShardState>) {
    let every = st.svc.config.node_stats.stats_update_interval.max(std::time::Duration::from_millis(500));
    let mut last: Option<(std::time::Instant, u64)> = None;
    loop {
        if st.svc.stopping.load(Ordering::Acquire) {
            return;
        }
        let stats = st.exec_all(|e, _| e.stats()).await;
        let tracks: u64 = stats.iter().map(|s| (s.tracks + s.downtracks) as u64).sum();
        let bytes: u64 = stats.iter().map(|s| s.udp_rx_bytes + s.udp_sent_bytes).sum();
        let now = std::time::Instant::now();
        st.svc.load_tracks.store(tracks, Ordering::Relaxed);
        if let Some((t, b)) = last {
            let secs = now.duration_since(t).as_secs_f64();
            if secs > 0.0 {
                st.svc.load_bytes_per_sec.store((bytes.saturating_sub(b) as f64 / secs) as u64, Ordering::Relaxed);
            }
        }
        last = Some((now, bytes));
        tokio::time::sleep(every).await;
    }
}

/// Raise the soft file-descriptor limit to the hard limit; returns the
/// limit in effect. A media server holds one descriptor per TCP client, so
/// the usual soft default of 1024 is far too low.
pub fn raise_nofile() -> u64 {
    let mut lim = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: plain syscalls on a stack struct
    unsafe {
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) != 0 {
            return 1024;
        }
        if lim.rlim_cur < lim.rlim_max {
            let want = libc::rlimit { rlim_cur: lim.rlim_max, rlim_max: lim.rlim_max };
            if libc::setrlimit(libc::RLIMIT_NOFILE, &want) == 0 {
                lim.rlim_cur = lim.rlim_max;
            }
        }
    }
    lim.rlim_cur
}

/// The per-shard connection limit: configured, or 90% of the descriptor
/// limit split across shards (the rest is left for UDP sockets, Redis,
/// webhooks and files).
pub fn per_shard_limit(configured: usize, nofile: u64, shards: usize) -> usize {
    if configured != 0 {
        return configured;
    }
    ((nofile.saturating_mul(9) / 10) as usize / shards.max(1)).max(64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_total_and_per_ip() {
        let l = ConnLimiter::new(3, 2);
        let a: IpAddr = "10.0.0.1".parse().unwrap();
        let b: IpAddr = "10.0.0.2".parse().unwrap();
        let g1 = l.admit(a).unwrap();
        let _g2 = l.admit(a).unwrap();
        assert!(l.admit(a).is_none(), "per-ip cap");
        let _g3 = l.admit(b).unwrap();
        assert!(l.admit(b).is_none(), "total cap");
        drop(g1);
        assert_eq!(l.open(), 2);
        assert!(l.admit(a).is_some(), "slot released on drop");
    }

    #[test]
    fn unlimited_when_zero() {
        let l = ConnLimiter::new(0, 0);
        let ip: IpAddr = "::1".parse().unwrap();
        let guards: Vec<_> = (0..1000).map(|_| l.admit(ip).unwrap()).collect();
        assert_eq!(l.open(), 1000);
        drop(guards);
        assert!(l.per_ip.borrow().is_empty());
    }

    #[test]
    fn livekit_limits() {
        let mut l = crabkit_config::LimitConfig::default();
        assert!(!limits_reached(&l, 1_000_000, u64::MAX), "no limits configured");
        l.num_tracks = 100;
        assert!(!limits_reached(&l, 99, 0));
        assert!(limits_reached(&l, 100, 0));
        l.num_tracks = 0;
        l.bytes_per_sec = 1e6;
        assert!(limits_reached(&l, 0, 1_000_000));
        assert!(!limits_reached(&l, 0, 999_999));
    }

    #[test]
    fn derived_limit() {
        assert_eq!(per_shard_limit(0, 1_048_576, 16), 58_982);
        assert_eq!(per_shard_limit(500, 1_048_576, 16), 500);
        assert_eq!(per_shard_limit(0, 1024, 64), 64);
    }
}
