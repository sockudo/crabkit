//! psrpc streams, wire-compatible with psrpc's `OpenStream` / stream handlers.
//!
//! Both directions carry `internal.Stream` envelopes:
//!
//! - the client opens with `Stream{open{node_id}}` on `Service|Method|topic|STR`;
//!   the server acks it on the client's `Service|nodeID|STR`;
//! - after that the client sends on the server channel and the server on the
//!   client channel; every `message` is acked with its request id and a
//!   message whose expiry has passed is dropped;
//! - either side ends the stream with `close{error, code}`.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use crossfire::mpsc::List;
use crossfire::{AsyncRx, MTx};
use futures_util::FutureExt;
use rustc_hash::FxHashMap;

use crate::bus::{Bus, Inner, Pending, PendingGuard, RequestOpts, Route, Selected, select_server};
use crate::channel;
use crate::error::{Code, Error};
use crate::internal::{self, ClaimRequest, ClaimResponse, StreamAck, StreamClose, StreamMessage, StreamOpen, stream::Body};
use crate::wire;

/// What a server learns from a stream's open request.
pub struct StreamInfo {
    /// the opening client's id (`StreamOpen.node_id`)
    pub node_id: String,
    pub metadata: HashMap<String, String>,
}

pub type StreamFuture = Pin<Box<dyn Future<Output = Result<(), Error>>>>;
/// Serves one stream; the stream closes (with the returned error) when the
/// future completes, unless it was closed already.
pub type StreamHandler = Rc<dyn Fn(Stream, StreamInfo) -> StreamFuture>;

pub(crate) struct ServedStream {
    service: &'static str,
    method: &'static str,
    require_claim: bool,
    handler: StreamHandler,
}

pub(crate) struct StreamState {
    id: String,
    /// where this side's messages go, and their local channel
    send_ch: String,
    local: String,
    timeout: Duration,
    inbound: RefCell<Option<MTx<List<Bytes>>>>,
    rx: AsyncRx<List<Bytes>>,
    acks: RefCell<FxHashMap<String, crossfire::oneshot::TxOneshot<()>>>,
    pending_acks: RefCell<tokio::task::JoinSet<()>>,
    closed: Cell<bool>,
    err: RefCell<Option<Error>>,
}

/// One end of an open psrpc stream (cheap to clone).
#[derive(Clone)]
pub struct Stream {
    st: Rc<StreamState>,
    bus: Bus,
}

fn stream_closed() -> Error {
    Error::new(Code::Canceled, "stream closed")
}

impl Stream {
    fn new(bus: &Bus, id: String, send_ch: String, local: String, timeout: Duration) -> Self {
        let (tx, rx) = crossfire::mpsc::unbounded_async::<Bytes>();
        let st = Rc::new(StreamState {
            id,
            send_ch,
            local,
            timeout,
            inbound: RefCell::new(Some(tx)),
            rx,
            acks: Default::default(),
            pending_acks: Default::default(),
            closed: Cell::new(false),
            err: RefCell::new(None),
        });
        bus.inner.streams.borrow_mut().insert(st.id.clone(), st.clone());
        Self { st, bus: bus.clone() }
    }

    pub fn id(&self) -> &str {
        &self.st.id
    }

    /// The error the stream closed with (`Canceled: stream closed` for a
    /// clean close); `None` while open.
    pub fn err(&self) -> Option<Error> {
        self.st.err.borrow().clone()
    }

    pub fn is_closed(&self) -> bool {
        self.st.closed.get()
    }

    /// The next message, `None` once the stream closed (after draining).
    pub async fn recv(&self) -> Option<Bytes> {
        self.st.rx.recv().await.ok()
    }

    /// Send a message and wait for its ack (`timeout` defaults to the
    /// stream's).
    pub async fn send(&self, msg: &[u8], timeout: Option<Duration>) -> Result<(), Error> {
        if let Some(e) = self.err() {
            return Err(e);
        }
        let timeout = timeout.unwrap_or(self.st.timeout);
        let request_id = crate::new_id("REQ_");
        let (tx, rx) = crossfire::oneshot::oneshot::<()>();
        self.st.acks.borrow_mut().insert(request_id.clone(), tx);
        let now = crate::unix_nanos();
        let is = internal::Stream {
            stream_id: self.st.id.clone(),
            request_id: request_id.clone(),
            sent_at: now,
            expiry: now + timeout.as_nanos() as i64,
            body: Some(Body::Message(StreamMessage { message: None, raw_message: Bytes::copy_from_slice(msg) })),
        };
        let sent = self.bus.publish(&self.st.send_ch, &self.st.local, &is).await;
        if let Err(e) = sent {
            self.st.acks.borrow_mut().remove(&request_id);
            return Err(Error::new(Code::Internal, e.msg));
        }
        let ack = rx.recv_async().fuse();
        let t = tokio::time::sleep(timeout).fuse();
        futures_util::pin_mut!(ack, t);
        let res = futures_util::select_biased! {
            a = ack => match a {
                Ok(()) => Ok(()),
                Err(_) => Err(self.err().unwrap_or_else(stream_closed)),
            },
            _ = t => Err(self.err().unwrap_or_else(Error::timed_out)),
        };
        self.st.acks.borrow_mut().remove(&request_id);
        res
    }

    /// Close the stream (`None` = a clean close) and tell the other side.
    pub async fn close(&self, cause: Option<Error>) {
        let cause = cause.unwrap_or_else(stream_closed);
        if !self.mark_closed(cause.clone()) {
            return;
        }
        // The handler can finish in the same scheduler turn as recv().
        // Publish the last ACK before close or the peer loses its send result.
        let mut acks = self.st.pending_acks.take();
        while acks.join_next().await.is_some() {}
        let now = crate::unix_nanos();
        let is = internal::Stream {
            stream_id: self.st.id.clone(),
            request_id: crate::new_id("REQ_"),
            sent_at: now,
            expiry: now + self.st.timeout.as_nanos() as i64,
            body: Some(Body::Close(StreamClose { error: cause.msg.clone(), code: cause.code.as_str().to_owned() })),
        };
        if let Err(e) = self.bus.publish(&self.st.send_ch, &self.st.local, &is).await {
            tracing::debug!(stream = %self.st.id, "psrpc stream close: {e}");
        }
    }

    /// Mark closed locally; false if it already was.
    fn mark_closed(&self, cause: Error) -> bool {
        mark_closed(&self.bus.inner, &self.st, cause)
    }
}

fn mark_closed(inner: &Inner, st: &StreamState, cause: Error) -> bool {
    if st.closed.replace(true) {
        return false;
    }
    *st.err.borrow_mut() = Some(cause);
    st.inbound.borrow_mut().take();
    st.acks.borrow_mut().clear();
    inner.streams.borrow_mut().remove(&st.id);
    true
}

/// Handle a non-open stream message for an existing stream.
fn on_stream(inner: &Rc<Inner>, st: Rc<StreamState>, is: internal::Stream) {
    match is.body {
        Some(Body::Ack(_)) => {
            if let Some(tx) = st.acks.borrow_mut().remove(&is.request_id) {
                tx.send(());
            }
        }
        Some(Body::Message(m)) => {
            let delivered = st.inbound.borrow().as_ref().is_some_and(|tx| tx.send(m.raw_message).is_ok());
            if !delivered {
                return;
            }
            let ack = internal::Stream {
                stream_id: is.stream_id,
                request_id: is.request_id,
                sent_at: is.sent_at,
                expiry: is.expiry,
                body: Some(Body::Ack(StreamAck {})),
            };
            let bus = Bus { inner: inner.clone() };
            let mut acks = st.pending_acks.borrow_mut();
            while acks.try_join_next().is_some() {}
            let st = st.clone();
            acks.spawn_local(async move {
                let _ = bus.publish(&st.send_ch, &st.local, &ack).await;
            });
        }
        Some(Body::Close(c)) => {
            mark_closed(inner, &st, Error::new(Code::parse(&c.code), c.error));
        }
        Some(Body::Open(_)) | None => {}
    }
}

fn decode_live(inner: &Inner, payload: &[u8]) -> Option<internal::Stream> {
    let is = wire::decode::<internal::Stream>(payload, &inner.compress)?;
    (crate::unix_nanos() < is.expiry).then_some(is)
}

pub(crate) fn on_client_message(inner: &Rc<Inner>, payload: &[u8]) {
    let Some(is) = decode_live(inner, payload) else { return };
    let st = inner.streams.borrow().get(&is.stream_id).cloned();
    if let Some(st) = st {
        on_stream(inner, st, is);
    }
}

pub(crate) fn on_server_message(inner: &Rc<Inner>, served: Rc<ServedStream>, payload: &[u8]) {
    let Some(is) = decode_live(inner, payload) else { return };
    if let Some(Body::Open(open)) = &is.body {
        let open = open.clone();
        tokio::task::spawn_local(serve_open(inner.clone(), served, is, open));
        return;
    }
    let st = inner.streams.borrow().get(&is.stream_id).cloned();
    if let Some(st) = st {
        on_stream(inner, st, is);
    }
}

/// Server side of an open request: claim (if required), ack, run the handler.
async fn serve_open(inner: Rc<Inner>, s: Rc<ServedStream>, is: internal::Stream, open: StreamOpen) {
    let bus = Bus { inner: inner.clone() };
    let deadline =
        Instant::now() + Duration::from_nanos((is.expiry - crate::unix_nanos()).max(0) as u64);
    if s.require_claim {
        let (tx, rx) = crossfire::oneshot::oneshot::<String>();
        inner.grants.borrow_mut().insert(is.request_id.clone(), tx);
        let bid = ClaimRequest {
            request_id: is.request_id.clone(),
            server_id: inner.server_id.clone(),
            affinity: 1.0,
            ..Default::default()
        };
        if bus.publish(&channel::client(s.service, &open.node_id, "CLAIM"), "", &bid).await.is_err() {
            inner.grants.borrow_mut().remove(&is.request_id);
            return;
        }
        let wait = rx.recv_async().fuse();
        let t = tokio::time::sleep(deadline.saturating_duration_since(Instant::now())).fuse();
        futures_util::pin_mut!(wait, t);
        let granted = futures_util::select_biased! {
            g = wait => g.ok(),
            _ = t => None,
        };
        inner.grants.borrow_mut().remove(&is.request_id);
        if granted.as_deref() != Some(inner.server_id.as_str()) {
            return;
        }
    }
    let stream = Stream::new(
        &bus,
        is.stream_id.clone(),
        channel::client(s.service, &open.node_id, "STR"),
        String::new(),
        crate::DEFAULT_TIMEOUT,
    );
    let ack = internal::Stream {
        stream_id: is.stream_id,
        request_id: is.request_id,
        sent_at: is.sent_at,
        expiry: is.expiry,
        body: Some(Body::Ack(StreamAck {})),
    };
    if let Err(e) = bus.publish(&stream.st.send_ch, "", &ack).await {
        stream.close(Some(e)).await;
        return;
    }
    tracing::debug!(service = s.service, method = s.method, stream = %stream.id(), "psrpc stream opened");
    let res = (s.handler)(stream.clone(), StreamInfo { node_id: open.node_id, metadata: open.metadata }).await;
    stream.close(res.err()).await;
}

impl Bus {
    /// Serve the stream method `service.method` on `topic`.
    pub async fn register_stream(
        &self,
        service: &'static str,
        method: &'static str,
        topic: &[&str],
        require_claim: bool,
        handler: StreamHandler,
    ) -> Result<(), Error> {
        let served = Rc::new(ServedStream { service, method, require_claim, handler });
        if require_claim {
            self.subscribe(channel::rpc(service, method, topic, "RCLAIM"), Route::Grants).await?;
        }
        self.subscribe(channel::rpc(service, method, topic, "STR"), Route::StreamServer(served)).await
    }

    async fn ensure_stream_client(&self, service: &'static str) -> Result<(), Error> {
        if self.inner.stream_services.borrow().contains(service) {
            return Ok(());
        }
        self.subscribe(channel::client(service, &self.inner.client_id, "STR"), Route::StreamClient).await?;
        self.inner.stream_services.borrow_mut().insert(service);
        Ok(())
    }

    /// Open a stream to the server of `service.method` on `topic`; resolves
    /// once the server acked the open (within `opts.timeout`).
    pub async fn open_stream(
        &self,
        service: &'static str,
        method: &'static str,
        topic: &[&str],
        opts: &RequestOpts,
    ) -> Result<Stream, Error> {
        if self.inner.closed.get() {
            return Err(Error::new(Code::Canceled, "client is closed"));
        }
        self.ensure_stream_client(service).await?;
        if opts.require_claim {
            self.ensure_client(service).await?;
        }
        let stream_id = crate::new_id("STR_");
        let request_id = crate::new_id("REQ_");
        let stream = Stream::new(
            self,
            stream_id.clone(),
            channel::rpc(service, method, topic, "STR"),
            format!("{method}.STR"),
            opts.timeout,
        );
        let (ack_tx, ack_rx) = crossfire::oneshot::oneshot::<()>();
        stream.st.acks.borrow_mut().insert(request_id.clone(), ack_tx);
        let (claim_tx, claim_rx) = crossfire::mpsc::unbounded_async::<ClaimRequest>();
        let (res_tx, res_rx) = crossfire::mpsc::unbounded_async::<internal::Response>();
        if opts.require_claim {
            self.inner.pending.borrow_mut().insert(request_id.clone(), Pending { claims: Some(claim_tx), responses: res_tx });
        }
        let _guard = PendingGuard(&self.inner, &request_id);
        let now = crate::unix_nanos();
        let deadline = Instant::now() + opts.timeout;
        let open = internal::Stream {
            stream_id,
            request_id: request_id.clone(),
            sent_at: now,
            expiry: now + opts.timeout.as_nanos() as i64,
            body: Some(Body::Open(StreamOpen { node_id: self.inner.client_id.clone(), metadata: opts.metadata.clone() })),
        };
        if let Err(e) = self.publish(&stream.st.send_ch, &stream.st.local, &open).await {
            stream.mark_closed(e.clone());
            return Err(Error::new(Code::Internal, e.msg));
        }
        if opts.require_claim {
            match select_server(&claim_rx, &res_rx, &opts.selection, deadline).await {
                Ok(Selected::Server(server_id)) => {
                    let grant = ClaimResponse { request_id: request_id.clone(), server_id };
                    if let Err(e) =
                        self.publish(&channel::rpc(service, method, topic, "RCLAIM"), &format!("{method}.RCLAIM"), &grant).await
                    {
                        stream.close(Some(e.clone())).await;
                        return Err(e);
                    }
                }
                Ok(Selected::Response(_)) => {}
                Err(e) => {
                    stream.close(Some(e.clone())).await;
                    return Err(e);
                }
            }
        }
        let ack = ack_rx.recv_async().fuse();
        let t = tokio::time::sleep(deadline.saturating_duration_since(Instant::now())).fuse();
        futures_util::pin_mut!(ack, t);
        let res = futures_util::select_biased! {
            a = ack => a.map_err(|_| stream.err().unwrap_or_else(stream_closed)),
            _ = t => Err(Error::timed_out()),
        };
        match res {
            Ok(()) => Ok(stream),
            Err(e) => {
                stream.close(Some(e.clone())).await;
                Err(e)
            }
        }
    }
}
