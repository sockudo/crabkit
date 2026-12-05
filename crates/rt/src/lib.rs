//! Thread-per-core runtime.
//!
//! The server runs `N` *shards*. Each shard is one OS thread, optionally pinned
//! to a CPU, driving its own single-threaded compio (io_uring) runtime. Shards
//! share nothing on the hot path: a room — with all its participants, tracks
//! and WebRTC sessions — lives on exactly one shard, so media forwarding never
//! takes a lock or crosses a cache line owned by another core.
//!
//! The only cross-shard communication is through per-shard crossfire MPSC
//! mailboxes ([`Mesh`]). Every shard has two lanes:
//!
//! * a **control** lane (unbounded, reliable): handing a freshly accepted
//!   signaling socket to the room's shard, API requests, subscriber-session
//!   control, stats. Low-rate, must never deadlock two shards and is never
//!   dropped.
//! * a **media** lane (bounded, lossy): forwarded RTP and other best-effort
//!   traffic. A sender never blocks; when the destination is behind, the
//!   message is dropped and counted ([`Mesh::try_send_media`]). The receiver
//!   always drains control first ([`Inbox::recv`]), so a media backlog never
//!   delays a handoff or a close.
//!
//! A shard that dies (its main future returns, it panics, or its runtime
//! fails to build) aborts the process by default: a node silently missing a
//! shard keeps accepting rooms it can never serve, while an orchestrator
//! restarts a dead process.

use std::collections::HashSet;
use std::future::{Future, poll_fn};
use std::io;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::thread::JoinHandle;

pub use compio;
pub use crossfire;

use crossfire::mpsc::{Array, List};
use crossfire::{AsyncRx, MTx, RecvError, TrySendError};

/// Default media-lane capacity per shard, in messages (each message is one
/// batch of packets from one source shard's processing step).
pub const DEFAULT_MEDIA_MAILBOX: usize = 8192;

/// Index of a shard, `0..n`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ShardId(pub u16);

impl ShardId {
    #[inline]
    pub fn index(self) -> usize {
        self.0 as usize
    }
}

impl std::fmt::Display for ShardId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "shard-{}", self.0)
    }
}

/// Per-destination counters (shared by every sender).
#[derive(Default)]
struct LaneCounters {
    control_sent: AtomicU64,
    media_sent: AtomicU64,
    media_dropped: AtomicU64,
}

/// Mailbox state of one shard, for metrics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MailboxStats {
    pub shard: u16,
    /// messages waiting in the control lane
    pub control_depth: usize,
    /// messages waiting in the media lane
    pub media_depth: usize,
    /// media lane capacity (messages)
    pub media_capacity: usize,
    /// control messages ever posted to this shard
    pub control_sent: u64,
    /// media messages ever accepted for this shard
    pub media_sent: u64,
    /// media messages dropped because this shard's media lane was full
    pub media_dropped: u64,
}

/// Senders to every shard's mailbox. Cheap to clone; `Send + Sync`.
pub struct Mesh<M: Send + 'static> {
    ctrl: Arc<[MTx<List<M>>]>,
    media: Arc<[MTx<Array<M>>]>,
    counters: Arc<[LaneCounters]>,
    media_capacity: usize,
}

impl<M: Send + 'static> Clone for Mesh<M> {
    fn clone(&self) -> Self {
        Self {
            ctrl: self.ctrl.clone(),
            media: self.media.clone(),
            counters: self.counters.clone(),
            media_capacity: self.media_capacity,
        }
    }
}

impl<M: Send + 'static> Mesh<M> {
    #[inline]
    pub fn len(&self) -> usize {
        self.ctrl.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.ctrl.is_empty()
    }

    /// Post a control message to `shard`. Never blocks and never drops (the
    /// control lane is unbounded: control traffic is low-rate and must never
    /// deadlock two shards).
    ///
    /// Returns the message back if that shard has shut down.
    #[inline]
    pub fn send(&self, shard: ShardId, msg: M) -> Result<(), M> {
        let r = self.ctrl[shard.index()].send(msg).map_err(|e| e.0);
        if r.is_ok() {
            self.counters[shard.index()].control_sent.fetch_add(1, Ordering::Relaxed);
        }
        r
    }

    /// Post a best-effort (media) message to `shard`. Never blocks: if the
    /// shard's media lane is full the message is dropped, counted, and handed
    /// back.
    #[inline]
    pub fn try_send_media(&self, shard: ShardId, msg: M) -> Result<(), M> {
        let c = &self.counters[shard.index()];
        match self.media[shard.index()].try_send(msg) {
            Ok(()) => {
                c.media_sent.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(TrySendError::Full(m)) | Err(TrySendError::Disconnected(m)) => {
                c.media_dropped.fetch_add(1, Ordering::Relaxed);
                Err(m)
            }
        }
    }

    pub fn shards(&self) -> impl ExactSizeIterator<Item = ShardId> + use<M> {
        (0..self.ctrl.len() as u16).map(ShardId)
    }

    /// Depth and drop counters of every shard's mailbox (index = shard).
    pub fn stats(&self) -> Vec<MailboxStats> {
        (0..self.ctrl.len())
            .map(|i| {
                let c = &self.counters[i];
                MailboxStats {
                    shard: i as u16,
                    control_depth: self.ctrl[i].len(),
                    media_depth: self.media[i].len(),
                    media_capacity: self.media_capacity,
                    control_sent: c.control_sent.load(Ordering::Relaxed),
                    media_sent: c.media_sent.load(Ordering::Relaxed),
                    media_dropped: c.media_dropped.load(Ordering::Relaxed),
                }
            })
            .collect()
    }
}

/// A shard's receiving end of both lanes.
pub struct Inbox<M: Send + 'static> {
    ctrl: AsyncRx<List<M>>,
    media: AsyncRx<Array<M>>,
}

impl<M: Send + 'static> Inbox<M> {
    /// Next message, control lane first. Errors once both lanes are closed
    /// (every [`Mesh`] dropped) and drained.
    pub async fn recv(&self) -> Result<M, RecvError> {
        if let Ok(m) = self.ctrl.try_recv() {
            return Ok(m);
        }
        if let Ok(m) = self.media.try_recv() {
            return Ok(m);
        }
        let mut ctrl = pin!(self.ctrl.recv());
        let mut media = pin!(self.media.recv());
        let (mut ctrl_done, mut media_done) = (false, false);
        poll_fn(|cx| {
            if !ctrl_done {
                match ctrl.as_mut().poll(cx) {
                    Poll::Ready(Ok(m)) => return Poll::Ready(Ok(m)),
                    Poll::Ready(Err(_)) => ctrl_done = true,
                    Poll::Pending => {}
                }
            }
            if !media_done {
                match media.as_mut().poll(cx) {
                    Poll::Ready(Ok(m)) => return Poll::Ready(Ok(m)),
                    Poll::Ready(Err(_)) => media_done = true,
                    Poll::Pending => {}
                }
            }
            if ctrl_done && media_done { Poll::Ready(Err(RecvError)) } else { Poll::Pending }
        })
        .await
    }

    /// Messages waiting (both lanes).
    pub fn len(&self) -> usize {
        self.ctrl.len() + self.media.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Build the mailboxes of `n` shards.
fn mailboxes<M: Send + 'static>(n: usize, media_capacity: usize) -> (Mesh<M>, Vec<Inbox<M>>) {
    let media_capacity = media_capacity.max(1);
    let mut ctrl_tx = Vec::with_capacity(n);
    let mut media_tx = Vec::with_capacity(n);
    let mut inboxes = Vec::with_capacity(n);
    for _ in 0..n {
        let (ctx, crx) = crossfire::mpsc::unbounded_async::<M>();
        let (mtx, mrx) = crossfire::mpsc::bounded_blocking_async::<M>(media_capacity);
        ctrl_tx.push(ctx);
        media_tx.push(mtx);
        inboxes.push(Inbox { ctrl: crx, media: mrx });
    }
    let counters: Vec<LaneCounters> = (0..n).map(|_| LaneCounters::default()).collect();
    let mesh = Mesh { ctrl: ctrl_tx.into(), media: media_tx.into(), counters: counters.into(), media_capacity };
    (mesh, inboxes)
}

/// Everything a shard's main future receives.
pub struct ShardCtx<M: Send + 'static> {
    pub id: ShardId,
    pub mesh: Mesh<M>,
    pub inbox: Inbox<M>,
}

/// Runtime settings.
#[derive(Debug, Clone)]
pub struct RtConfig {
    /// Number of shards; `0` = one per available CPU.
    pub threads: usize,
    /// Pin shard `i` to the i-th CPU in the process's affinity mask.
    pub pin: bool,
    /// io_uring submission queue entries per shard.
    pub ring_entries: u32,
    /// Media-lane capacity per shard, in messages.
    pub media_mailbox: usize,
    /// Abort the process when a shard thread ends (its main future returns,
    /// it panics, or its runtime cannot be built). Servers keep this on: a
    /// dead shard silently loses every room hashed to it.
    pub abort_on_shard_exit: bool,
}

impl Default for RtConfig {
    fn default() -> Self {
        Self { threads: 0, pin: true, ring_entries: 4096, media_mailbox: DEFAULT_MEDIA_MAILBOX, abort_on_shard_exit: true }
    }
}

impl RtConfig {
    pub fn resolved_threads(&self) -> usize {
        if self.threads > 0 {
            self.threads
        } else {
            std::thread::available_parallelism().map_or(1, |n| n.get())
        }
    }
}

/// Aborts the process when dropped while armed: a shard thread ending, by
/// returning or by unwinding.
struct ShardGuard {
    shard: usize,
    armed: bool,
}

impl Drop for ShardGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let how = if std::thread::panicking() { "panicked" } else { "exited" };
        tracing::error!(shard = self.shard, "shard thread {how}; aborting the process");
        eprintln!("crabkit: shard {} {how}; aborting the process", self.shard);
        std::process::abort();
    }
}

/// Running shards; join to wait for shutdown.
pub struct Runtime<M: Send + 'static> {
    pub mesh: Mesh<M>,
    threads: Vec<JoinHandle<()>>,
}

impl<M: Send + 'static> Runtime<M> {
    /// Spawn the shards. `main` is invoked once per shard *on that shard's
    /// thread* and its future is driven to completion there.
    pub fn start<F, Fut>(cfg: &RtConfig, main: F) -> io::Result<Self>
    where
        F: Fn(ShardCtx<M>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        let n = cfg.resolved_threads();
        if n > u16::MAX as usize {
            return Err(io::Error::other("too many shards"));
        }
        let cpus = cpu_list();
        tracing::info!("shards: {n}");

        let (mesh, inboxes) = mailboxes::<M>(n, cfg.media_mailbox);
        let main = Arc::new(main);

        let mut threads = Vec::with_capacity(n);
        for (i, inbox) in inboxes.into_iter().enumerate() {
            let id = ShardId(i as u16);
            let mesh = mesh.clone();
            let main = main.clone();
            let cpu = (cfg.pin && !cpus.is_empty()).then(|| cpus[i % cpus.len()]);
            let ring_entries = cfg.ring_entries;
            let abort = cfg.abort_on_shard_exit;
            let handle = std::thread::Builder::new()
                .name(format!("crabkit-{i}"))
                .spawn(move || {
                    let mut guard = ShardGuard { shard: i, armed: abort };
                    let mut proactor = compio::driver::ProactorBuilder::new();
                    proactor.capacity(ring_entries).coop_taskrun(true).single_issuer(true);
                    let mut builder = compio::runtime::RuntimeBuilder::new();
                    builder.with_proactor(proactor);
                    if let Some(cpu) = cpu {
                        builder.thread_affinity(HashSet::from([cpu]));
                    }
                    let rt = match builder.build() {
                        Ok(rt) => rt,
                        Err(e) => {
                            tracing::error!(shard = i, "failed to build runtime: {e}");
                            return; // the guard aborts
                        }
                    };
                    tracing::debug!(shard = i, ?cpu, "shard started");
                    rt.block_on(main(ShardCtx { id, mesh, inbox }));
                    drop(rt);
                    guard.armed = false;
                })?;
            threads.push(handle);
        }
        Ok(Self { mesh, threads })
    }

    pub fn join(self) {
        for t in self.threads {
            let _ = t.join();
        }
    }
}

/// CPUs this process may run on, in order.
fn cpu_list() -> Vec<usize> {
    // SAFETY: plain libc calls on a zeroed, properly sized cpu_set_t.
    #[cfg(target_os = "linux")]
    unsafe {
        let mut set: libc_cpu::cpu_set_t = std::mem::zeroed();
        if libc_cpu::sched_getaffinity(0, size_of::<libc_cpu::cpu_set_t>(), &mut set) == 0 {
            return (0..libc_cpu::CPU_SETSIZE as usize)
                .filter(|&c| libc_cpu::cpu_isset(c, &set))
                .collect();
        }
    }
    (0..std::thread::available_parallelism().map_or(1, |n| n.get())).collect()
}

#[cfg(target_os = "linux")]
mod libc_cpu {
    pub const CPU_SETSIZE: i32 = 1024;
    #[repr(C)]
    pub struct cpu_set_t {
        bits: [u64; 16],
    }
    pub fn cpu_isset(cpu: usize, set: &cpu_set_t) -> bool {
        set.bits[cpu / 64] & (1 << (cpu % 64)) != 0
    }
    unsafe extern "C" {
        pub fn sched_getaffinity(pid: i32, size: usize, set: *mut cpu_set_t) -> i32;
    }
}

/// Stable shard assignment for a room name (FNV-1a; independent of process
/// hash seeds so every shard — and every node — agrees).
pub fn shard_for(key: &str, shards: usize) -> ShardId {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in key.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    ShardId((h % shards.max(1) as u64) as u16)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shards_receive_messages() {
        let cfg = RtConfig { threads: 3, pin: false, ring_entries: 64, abort_on_shard_exit: false, ..Default::default() };
        let (done_tx, done_rx) = std::sync::mpsc::channel::<(u16, u32)>();
        let done_tx = std::sync::Mutex::new(done_tx);
        let done_tx = Arc::new(done_tx);
        let rt = Runtime::<u32>::start(&cfg, move |ctx| {
            let done = done_tx.lock().unwrap().clone();
            async move {
                // every shard posts its id to the next shard
                let next = ShardId((ctx.id.0 + 1) % ctx.mesh.len() as u16);
                ctx.mesh.send(next, u32::from(ctx.id.0) + 100).unwrap();
                let got = ctx.inbox.recv().await.unwrap();
                done.send((ctx.id.0, got)).unwrap();
            }
        })
        .unwrap();
        let mut got: Vec<_> = (0..3).map(|_| done_rx.recv().unwrap()).collect();
        got.sort();
        assert_eq!(got, vec![(0, 102), (1, 100), (2, 101)]);
        rt.join();
    }

    #[test]
    fn media_lane_drops_when_full() {
        let (mesh, inboxes) = mailboxes::<u32>(2, 2);
        assert!(mesh.try_send_media(ShardId(1), 1).is_ok());
        assert!(mesh.try_send_media(ShardId(1), 2).is_ok());
        assert_eq!(mesh.try_send_media(ShardId(1), 3), Err(3));
        // control is never dropped, however full the media lane is
        for i in 0..10_000 {
            assert!(mesh.send(ShardId(1), i).is_ok());
        }
        let st = mesh.stats();
        assert_eq!(st[1].media_depth, 2);
        assert_eq!(st[1].media_sent, 2);
        assert_eq!(st[1].media_dropped, 1);
        assert_eq!(st[1].control_depth, 10_000);
        assert_eq!(st[1].control_sent, 10_000);
        assert_eq!(st[0], MailboxStats { media_capacity: 2, ..Default::default() });
        assert_eq!(inboxes[1].len(), 10_002);
    }

    #[test]
    fn control_lane_first() {
        let (mesh, mut inboxes) = mailboxes::<u32>(1, 16);
        let inbox = inboxes.pop().unwrap();
        for i in 0..4 {
            mesh.try_send_media(ShardId(0), 100 + i).unwrap();
        }
        mesh.send(ShardId(0), 1).unwrap();
        mesh.send(ShardId(0), 2).unwrap();
        let rt = compio::runtime::Runtime::new().unwrap();
        let got: Vec<u32> = rt.block_on(async {
            let mut v = Vec::new();
            for _ in 0..6 {
                v.push(inbox.recv().await.unwrap());
            }
            v
        });
        assert_eq!(got, vec![1, 2, 100, 101, 102, 103]);
        // a media message wakes a waiting receiver
        let m2 = mesh.clone();
        let got = rt.block_on(async {
            compio::runtime::spawn(async move { m2.try_send_media(ShardId(0), 7).unwrap() }).detach();
            inbox.recv().await.unwrap()
        });
        assert_eq!(got, 7);
        drop(mesh);
        assert!(rt.block_on(inbox.recv()).is_err());
    }

    #[test]
    fn stable_sharding() {
        assert_eq!(shard_for("room-a", 16), shard_for("room-a", 16));
    }
}
