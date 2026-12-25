//! Single-threaded queue with async drain, for shard-local producer/consumer
//! pairs (room logic → a participant's WebSocket writer task, the engine →
//! an ICE-TCP / TURN stream writer).
//!
//! No atomics: everything on a shard runs on one thread.
//!
//! A queue may be bounded ([`LocalQueue::bounded`]) by item count and/or
//! queued bytes, with one of two overflow policies:
//!
//! * [`Overflow::Close`] — for reliable streams (signalling): a consumer that
//!   falls this far behind is treated as dead. The queue drops its backlog,
//!   closes, and reports [`LocalQueue::overflowed`]; the owner disconnects it.
//! * [`Overflow::DropNewest`] — for media streams (ICE-TCP, TURN): the item
//!   that does not fit is dropped and counted ([`LocalQueue::dropped`]); the
//!   stream itself stays up.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

/// What a bounded queue does with an item that does not fit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Overflow {
    /// drop the backlog and close the queue (slow consumer)
    Close,
    /// drop the new item, keep the queue open
    DropNewest,
}

/// Bounds of a [`LocalQueue`]. `0` = unlimited.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueLimits {
    pub max_items: usize,
    pub max_bytes: usize,
    pub overflow: Overflow,
}

impl QueueLimits {
    pub const UNBOUNDED: Self = Self { max_items: 0, max_bytes: 0, overflow: Overflow::DropNewest };

    /// Media stream: drop frames past `max_bytes` queued.
    pub const fn media(max_bytes: usize) -> Self {
        Self { max_items: 0, max_bytes, overflow: Overflow::DropNewest }
    }

    /// Reliable stream: close past `max_items` or `max_bytes` queued.
    pub const fn reliable(max_items: usize, max_bytes: usize) -> Self {
        Self { max_items, max_bytes, overflow: Overflow::Close }
    }
}

/// Byte budget per participant signal queue before it counts as a slow
/// consumer and is disconnected (a JoinResponse for a 10k-participant room is
/// a few MiB, so this leaves room for one plus a burst).
pub const SIGNAL_QUEUE_MAX_BYTES: usize = 16 << 20;
/// Message budget per participant signal queue.
pub const SIGNAL_QUEUE_MAX_ITEMS: usize = 8192;
/// Byte budget of a media stream queue (ICE-TCP / TURN-TCP): frames past it
/// are dropped (~0.8 s of a 10 Mbit/s subscriber).
pub const MEDIA_QUEUE_MAX_BYTES: usize = 1 << 20;

struct Inner<T> {
    items: RefCell<VecDeque<T>>,
    waker: Cell<Option<Waker>>,
    closed: Cell<bool>,
    limits: QueueLimits,
    size_of: fn(&T) -> usize,
    bytes: Cell<usize>,
    dropped: Cell<u64>,
    overflowed: Cell<bool>,
}

/// Cloneable handle; all clones share the same queue.
pub struct LocalQueue<T> {
    inner: Rc<Inner<T>>,
}

impl<T> Clone for LocalQueue<T> {
    fn clone(&self) -> Self {
        Self { inner: self.inner.clone() }
    }
}

impl<T> Default for LocalQueue<T> {
    fn default() -> Self {
        Self::new()
    }
}

fn zero_size<T>(_: &T) -> usize {
    0
}

impl<T> LocalQueue<T> {
    /// Unbounded queue.
    pub fn new() -> Self {
        Self::bounded(QueueLimits::UNBOUNDED, zero_size::<T>)
    }

    /// Queue bounded by `limits`; `size_of` gives an item's size in bytes
    /// (only consulted when `limits.max_bytes > 0`).
    pub fn bounded(limits: QueueLimits, size_of: fn(&T) -> usize) -> Self {
        Self {
            inner: Rc::new(Inner {
                items: RefCell::new(VecDeque::new()),
                waker: Cell::new(None),
                closed: Cell::new(false),
                limits,
                size_of,
                bytes: Cell::new(0),
                dropped: Cell::new(0),
                overflowed: Cell::new(false),
            }),
        }
    }

    /// Enqueue; returns `false` (dropping `item`) if the queue is closed or
    /// the item does not fit (see [`Overflow`]).
    pub fn push(&self, item: T) -> bool {
        let inner = &*self.inner;
        if inner.closed.get() {
            return false;
        }
        let lim = inner.limits;
        let size = if lim.max_bytes > 0 { (inner.size_of)(&item) } else { 0 };
        let len = inner.items.borrow().len();
        let over_items = lim.max_items > 0 && len >= lim.max_items;
        // a single item larger than the budget still goes into an empty queue
        let over_bytes = lim.max_bytes > 0 && len > 0 && inner.bytes.get().saturating_add(size) > lim.max_bytes;
        if over_items || over_bytes {
            inner.dropped.set(inner.dropped.get() + 1);
            if lim.overflow == Overflow::Close {
                inner.overflowed.set(true);
                inner.items.borrow_mut().clear();
                inner.bytes.set(0);
                self.close();
            }
            return false;
        }
        inner.bytes.set(inner.bytes.get() + size);
        inner.items.borrow_mut().push_back(item);
        if let Some(w) = inner.waker.take() {
            w.wake();
        }
        true
    }

    /// Everything queued right now.
    pub fn take_all(&self) -> Vec<T> {
        self.inner.bytes.set(0);
        self.inner.items.borrow_mut().drain(..).collect()
    }

    pub fn len(&self) -> usize {
        self.inner.items.borrow().len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.items.borrow().is_empty()
    }

    /// Bytes queued (as counted by the queue's `size_of`).
    pub fn queued_bytes(&self) -> usize {
        self.inner.bytes.get()
    }

    /// Items refused because they did not fit.
    pub fn dropped(&self) -> u64 {
        self.inner.dropped.get()
    }

    /// A [`Overflow::Close`] queue closed itself because its consumer fell
    /// behind.
    pub fn overflowed(&self) -> bool {
        self.inner.overflowed.get()
    }

    pub fn limits(&self) -> QueueLimits {
        self.inner.limits
    }

    pub fn close(&self) {
        self.inner.closed.set(true);
        if let Some(w) = self.inner.waker.take() {
            w.wake();
        }
    }

    pub fn is_closed(&self) -> bool {
        self.inner.closed.get()
    }

    /// Whether two handles refer to the same queue.
    pub fn same(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.inner, &other.inner)
    }

    /// Wait until items are available, then move them all into `out`.
    /// Returns `false` once closed and drained.
    pub async fn drain_into(&self, out: &mut Vec<T>) -> bool {
        poll_fn(|cx| {
            let mut items = self.inner.items.borrow_mut();
            if !items.is_empty() {
                out.extend(items.drain(..));
                self.inner.bytes.set(0);
                return Poll::Ready(true);
            }
            if self.inner.closed.get() {
                return Poll::Ready(false);
            }
            self.inner.waker.set(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await
    }
}

impl LocalQueue<Vec<u8>> {
    /// Media frame queue: frames past `max_bytes` queued are dropped.
    pub fn media(max_bytes: usize) -> Self {
        Self::bounded(QueueLimits::media(max_bytes), Vec::len)
    }
}

impl LocalQueue<crate::signal_item::SignalItem> {
    /// A participant's signal queue: closes (slow consumer) past
    /// [`SIGNAL_QUEUE_MAX_ITEMS`] messages or [`SIGNAL_QUEUE_MAX_BYTES`]. A
    /// shared broadcast counts its full encoded size in every queue holding
    /// it (the budget bounds how far this consumer lags, as before).
    pub fn signal() -> Self {
        Self::bounded(QueueLimits::reliable(SIGNAL_QUEUE_MAX_ITEMS, SIGNAL_QUEUE_MAX_BYTES), |m| m.encoded_len())
    }
}

/// Edge-triggered wake-up for a single waiting task.
#[derive(Default)]
pub struct Notify {
    flag: Cell<bool>,
    waker: Cell<Option<Waker>>,
}

impl Notify {
    pub fn notify(&self) {
        self.flag.set(true);
        if let Some(w) = self.waker.take() {
            w.wake();
        }
    }

    pub async fn notified(&self) {
        poll_fn(|cx| {
            if self.flag.replace(false) {
                Poll::Ready(())
            } else {
                self.waker.set(Some(cx.waker().clone()));
                Poll::Pending
            }
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unbounded_never_drops() {
        let q: LocalQueue<u32> = LocalQueue::new();
        for i in 0..100_000 {
            assert!(q.push(i));
        }
        assert_eq!(q.len(), 100_000);
        assert_eq!(q.dropped(), 0);
    }

    #[test]
    fn media_drops_past_byte_cap() {
        let q = LocalQueue::media(10);
        assert!(q.push(vec![0; 6]));
        assert!(!q.push(vec![0; 6]));
        assert!(q.push(vec![0; 4]));
        assert!(!q.push(vec![0; 1]));
        assert_eq!(q.dropped(), 2);
        assert_eq!(q.queued_bytes(), 10);
        assert!(!q.is_closed() && !q.overflowed());
        assert_eq!(q.take_all().len(), 2);
        assert_eq!(q.queued_bytes(), 0);
        // an oversized frame still goes through an empty queue
        assert!(q.push(vec![0; 64]));
    }

    #[test]
    fn reliable_closes_on_overflow() {
        let q: LocalQueue<u32> = LocalQueue::bounded(QueueLimits::reliable(3, 0), |_| 0);
        assert!(q.push(1) && q.push(2) && q.push(3));
        assert!(!q.push(4));
        assert!(q.overflowed() && q.is_closed());
        assert!(q.is_empty(), "backlog dropped so the writer ends promptly");
        assert!(!q.push(5));
    }

    #[test]
    fn signal_queue_counts_bytes() {
        use crabkit_proto as pb;
        let q = LocalQueue::signal();
        let msg = |n: usize| {
            crate::signal_item::SignalItem::Owned(pb::SignalResponse {
                message: Some(pb::signal_response::Message::RefreshToken("x".repeat(n))),
            })
        };
        assert!(q.push(msg(SIGNAL_QUEUE_MAX_BYTES / 2)));
        assert!(q.queued_bytes() > SIGNAL_QUEUE_MAX_BYTES / 2);
        assert!(!q.push(msg(SIGNAL_QUEUE_MAX_BYTES / 2)));
        assert!(q.overflowed());
    }

    #[test]
    fn drain_resets_bytes() {
        let q = LocalQueue::media(100);
        q.push(vec![1; 60]);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let mut out = Vec::new();
        assert!(rt.block_on(q.drain_into(&mut out)));
        assert_eq!(q.queued_bytes(), 0);
        assert!(q.push(vec![1; 60]));
    }
}
