//! Prometheus exposition (served on `prometheus_port`, like livekit-server).
//!
//! Counters live as plain integers inside each shard's engine; a scrape asks
//! every shard for a snapshot over the mesh, so the media path never touches
//! a shared atomic.

use std::fmt::Write as _;
use std::rc::Rc;

use crabkit_http::Response;
use crabkit_rtc::EngineStats;

use crate::ctx::ShardState;

pub async fn render(st: &Rc<ShardState>) -> Response {
    let stats: Vec<EngineStats> = st.exec_all(|e, _| e.stats()).await;
    let sum = |f: fn(&EngineStats) -> u64| stats.iter().map(f).sum::<u64>();
    let mut out = String::with_capacity(4096);
    let node = &st.svc.node_id;
    let mut gauge = |name: &str, help: &str, v: u64| {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} gauge\n{name}{{node_id=\"{node}\"}} {v}");
    };
    gauge("livekit_room_total", "Rooms on this node", sum(|s| s.rooms as u64));
    gauge("livekit_participant_total", "Participants on this node", sum(|s| s.participants as u64));
    gauge("livekit_track_published_total", "Published tracks", sum(|s| s.tracks as u64));
    gauge("livekit_track_subscribed_total", "Subscribed tracks (downtracks)", sum(|s| s.downtracks as u64));
    gauge("crabkit_peer_connections", "WebRTC peer connections", sum(|s| s.peer_connections as u64));
    gauge("crabkit_publishers", "Participants publishing media", sum(|s| s.publishers as u64));
    let mut counter = |name: &str, help: &str, labels: &[(&str, u64)]| {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} counter");
        for (l, v) in labels {
            let _ = writeln!(out, "{name}{{node_id=\"{node}\",{l}}} {v}");
        }
    };
    counter(
        "livekit_packet_total",
        "UDP packets by direction",
        &[("direction=\"incoming\"", sum(|s| s.udp_rx_packets)), ("direction=\"outgoing\"", sum(|s| s.udp_sent_packets))],
    );
    counter(
        "livekit_packet_bytes",
        "UDP bytes by direction",
        &[("direction=\"incoming\"", sum(|s| s.udp_rx_bytes)), ("direction=\"outgoing\"", sum(|s| s.udp_sent_bytes))],
    );
    counter(
        "crabkit_udp_dropped_total",
        "Datagrams dropped on send (full socket buffer / no route)",
        &[("kind=\"send\"", sum(|s| s.udp_dropped)), ("kind=\"unroutable\"", sum(|s| s.udp_unroutable))],
    );
    counter(
        "crabkit_media_dropped_total",
        "Media dropped under backpressure",
        &[
            ("kind=\"relay_batch\"", sum(|s| s.relay_dropped_batches)),
            ("kind=\"relay_message\"", sum(|s| s.relay_dropped_msgs)),
            ("kind=\"ice_tcp\"", sum(|s| s.tcp_dropped)),
            ("kind=\"data\"", sum(|s| s.data_dropped)),
        ],
    );
    {
        use std::sync::atomic::Ordering::Relaxed;
        let svc = &st.svc;
        let mut one = |name: &str, kind: &str, help: &str, v: f64| {
            let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}\n{name}{{node_id=\"{node}\"}} {v}");
        };
        one("crabkit_tcp_connections", "gauge", "Open TCP connections (HTTP/WebSocket, ICE-TCP, TURN)", crate::limits::OPEN.load(Relaxed) as f64);
        one("crabkit_tcp_connections_limit", "gauge", "TCP connections each shard accepts", svc.conn_limit as f64);
        one("crabkit_tcp_connections_refused_total", "counter", "Connections refused by the connection limits", crate::limits::REFUSED.load(Relaxed) as f64);
        one("crabkit_webhook_queued", "gauge", "Webhook events waiting to be dispatched", st.webhooks.queued() as f64);
        one("crabkit_webhook_dropped_total", "counter", "Webhook events dropped on a full queue", crabkit_webhook::DROPPED.load(Relaxed) as f64);
        one("crabkit_webhook_failed_total", "counter", "Webhook deliveries that failed every attempt", crabkit_webhook::FAILED.load(Relaxed) as f64);
        one("crabkit_redis_connection_errors_total", "counter", "Redis commands failed on connection errors or timeouts", crabkit_redis::CONNECTION_ERRORS.load(Relaxed) as f64);
        one("crabkit_cluster_rooms_evicted_total", "counter", "Local rooms given up because another node took them over while this node was cut off", crate::cluster::EVICTED_ROOMS.load(Relaxed) as f64);
        one("crabkit_draining", "gauge", "1 while the node drains for shutdown", f64::from(u8::from(svc.draining.load(Relaxed))));
        let hb = svc.last_heartbeat.load(Relaxed);
        if hb > 0 {
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs() as i64);
            one("crabkit_cluster_heartbeat_age_seconds", "gauge", "Seconds since the last successful cluster heartbeat", (now - hb) as f64);
        }
        let p = process_stats();
        one("process_resident_memory_bytes", "gauge", "Resident memory size in bytes", p.rss as f64);
        one("process_cpu_seconds_total", "counter", "User and system CPU time in seconds", p.cpu_seconds);
        one("process_open_fds", "gauge", "Open file descriptors", p.open_fds as f64);
        one("process_max_fds", "gauge", "File descriptor limit", p.max_fds as f64);
        let _ = writeln!(
            out,
            "# HELP crabkit_build_info Build information\n# TYPE crabkit_build_info gauge\ncrabkit_build_info{{node_id=\"{node}\",version=\"{}\"}} 1",
            crate::VERSION
        );
    }
    let mailboxes = st.mesh.stats();
    let _ = writeln!(out, "# HELP crabkit_shard_mailbox_depth Messages waiting in a shard's mailbox\n# TYPE crabkit_shard_mailbox_depth gauge");
    for m in &mailboxes {
        let _ = writeln!(out, "crabkit_shard_mailbox_depth{{node_id=\"{node}\",shard=\"{}\",lane=\"control\"}} {}", m.shard, m.control_depth);
        let _ = writeln!(out, "crabkit_shard_mailbox_depth{{node_id=\"{node}\",shard=\"{}\",lane=\"media\"}} {}", m.shard, m.media_depth);
    }
    let _ = writeln!(out, "# HELP crabkit_shard_mailbox_dropped_total Media messages dropped on a full shard mailbox\n# TYPE crabkit_shard_mailbox_dropped_total counter");
    for m in &mailboxes {
        let _ = writeln!(out, "crabkit_shard_mailbox_dropped_total{{node_id=\"{node}\",shard=\"{}\"}} {}", m.shard, m.media_dropped);
    }
    let _ = writeln!(out, "# HELP crabkit_shard_subscriber_sessions Subscriber sessions hosted per shard\n# TYPE crabkit_shard_subscriber_sessions gauge");
    for (i, s) in stats.iter().enumerate() {
        let _ = writeln!(out, "crabkit_shard_subscriber_sessions{{node_id=\"{node}\",shard=\"{i}\"}} {}", s.subscriber_sessions);
    }
    Response::bytes(200, "text/plain; version=0.0.4", out.into_bytes())
}

#[derive(Default)]
struct ProcessStats {
    rss: u64,
    cpu_seconds: f64,
    open_fds: u64,
    max_fds: u64,
}

/// Standard `process_*` metrics from procfs.
#[cfg(target_os = "linux")]
fn process_stats() -> ProcessStats {
    let mut p = ProcessStats::default();
    // SAFETY: sysconf has no preconditions
    let (page, ticks) = unsafe { (libc::sysconf(libc::_SC_PAGESIZE), libc::sysconf(libc::_SC_CLK_TCK)) };
    if let Ok(statm) = std::fs::read_to_string("/proc/self/statm")
        && let Some(pages) = statm.split_whitespace().nth(1).and_then(|v| v.parse::<u64>().ok())
    {
        p.rss = pages * page.max(1) as u64;
    }
    // fields after the parenthesised command name; utime and stime are 14 and 15
    if let Ok(stat) = std::fs::read_to_string("/proc/self/stat")
        && let Some((_, rest)) = stat.rsplit_once(')')
    {
        let f: Vec<&str> = rest.split_whitespace().collect();
        let t = |i: usize| f.get(i).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
        p.cpu_seconds = (t(11) + t(12)) as f64 / ticks.max(1) as f64;
    }
    p.open_fds = std::fs::read_dir("/proc/self/fd").map_or(0, |d| d.count() as u64);
    let mut lim = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: getrlimit writes into the stack struct
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) } == 0 {
        p.max_fds = lim.rlim_cur;
    }
    p
}

/// No process stats source on other targets: zeros.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn process_stats() -> ProcessStats {
    ProcessStats::default()
}

/// Standard `process_*` metrics from libproc and getrusage (macOS has no
/// procfs).
#[cfg(target_os = "macos")]
fn process_stats() -> ProcessStats {
    let mut p = ProcessStats::default();
    // SAFETY: getpid has no preconditions
    let pid = unsafe { libc::getpid() };
    // SAFETY: proc_taskinfo is plain data, valid when zeroed
    let mut task: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
    let size = size_of::<libc::proc_taskinfo>() as libc::c_int;
    // SAFETY: `task` has room for `size` bytes; proc_pidinfo writes at most
    // that many and returns the byte count written.
    let n = unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDTASKINFO, 0, (&raw mut task).cast(), size) };
    if n == size {
        p.rss = task.pti_resident_size;
    }
    // CPU time from getrusage: proc_taskinfo's pti_total_user/system are Mach
    // absolute time units, which are not nanoseconds on Apple Silicon
    // SAFETY: rusage is plain data, valid when zeroed
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: getrusage fills the stack struct for this process
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) } == 0 {
        let secs = |t: libc::timeval| t.tv_sec as f64 + f64::from(t.tv_usec) / 1e6;
        p.cpu_seconds = secs(usage.ru_utime) + secs(usage.ru_stime);
    }
    // open fds: a null buffer returns the size of the whole fd table (open or
    // not), so read the list into a buffer of that size and count the entries
    // SAFETY: a null buffer with size 0 only asks for the required size.
    let need = unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDLISTFDS, 0, std::ptr::null_mut(), 0) };
    if need > 0 {
        let entry = size_of::<libc::proc_fdinfo>();
        let mut fds: Vec<libc::proc_fdinfo> = Vec::with_capacity(need as usize / entry + 1);
        let cap = (fds.capacity() * entry) as libc::c_int;
        // SAFETY: the buffer has room for `cap` bytes; the kernel writes at
        // most that many and returns the byte count. The Vec's length stays 0,
        // so no entry is ever read.
        let got = unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDLISTFDS, 0, fds.as_mut_ptr().cast(), cap) };
        if got > 0 {
            p.open_fds = got as u64 / entry as u64;
        }
    }
    let mut lim = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: getrlimit writes into the stack struct
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) } == 0 {
        p.max_fds = lim.rlim_cur;
    }
    p
}
