//! The message bus: one pub/sub connection, a client identity and a server
//! identity, and the routing of every subscribed channel.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use bytes::Bytes;
use crossfire::mpsc::List;
use crossfire::{AsyncRx, MTx};
use futures_util::FutureExt;
use prost::{Message, Name};
use rustc_hash::FxHashMap;

use crate::channel;
use crate::error::{Code, Error};
use crate::internal::{ClaimRequest, ClaimResponse, Request, Response};
use crate::wire::{self, Compress};

/// How long a queue RPC's dedupe lock lives (psrpc `lockExpiration`).
const QUEUE_LOCK_MS: u64 = 5000;
const SUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(5);

pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(3);
pub const DEFAULT_AFFINITY_TIMEOUT: Duration = Duration::from_secs(1);
pub const DEFAULT_SHORT_CIRCUIT: Duration = Duration::from_millis(200);

/// Server selection for claimed RPCs (psrpc `SelectionOpts`).
#[derive(Debug, Clone, Copy)]
pub struct Selection {
    pub min_affinity: f32,
    pub max_affinity: f32,
    pub accept_first: bool,
    pub affinity_timeout: Duration,
    pub short_circuit: Duration,
}

impl Selection {
    /// psrpc's default for a method without an affinity function.
    pub const FIRST: Selection = Selection {
        min_affinity: 0.0,
        max_affinity: 0.0,
        accept_first: true,
        affinity_timeout: DEFAULT_AFFINITY_TIMEOUT,
        short_circuit: Duration::ZERO,
    };
    /// psrpc's default for a method with an affinity function.
    pub const AFFINITY: Selection = Selection {
        min_affinity: 0.0,
        max_affinity: 0.0,
        accept_first: false,
        affinity_timeout: DEFAULT_AFFINITY_TIMEOUT,
        short_circuit: DEFAULT_SHORT_CIRCUIT,
    };
}

/// Per-call options.
#[derive(Debug, Clone)]
pub struct RequestOpts {
    pub timeout: Duration,
    /// the method is claimed (servers bid, the caller grants one)
    pub require_claim: bool,
    pub selection: Selection,
    /// total attempts on timeouts / no response (1 = no retry)
    pub attempts: u32,
    /// how much longer each retry may take (psrpc `RetryOptions.Backoff`)
    pub backoff: Duration,
    /// double the timeout on each retry instead of adding `backoff`
    pub double_timeout: bool,
    /// wait `base * 2^(attempt-1) * rand[1,2)` before a retry (0 = none)
    pub retry_wait: Duration,
    /// `ResourceExhausted` is retried too
    pub retry_exhausted: bool,
    /// an outer retry loop around the whole schedule (LiveKit stacks its
    /// default retry interceptor on top of the egress client's own)
    pub outer_attempts: u32,
    pub metadata: HashMap<String, String>,
}

impl RequestOpts {
    /// A claimed single-server RPC with psrpc's defaults.
    pub fn claimed(timeout: Duration) -> Self {
        Self {
            timeout,
            require_claim: true,
            selection: Selection::FIRST,
            attempts: 1,
            backoff: Duration::ZERO,
            double_timeout: false,
            retry_wait: Duration::ZERO,
            retry_exhausted: false,
            outer_attempts: 1,
            metadata: HashMap::new(),
        }
    }

    /// LiveKit's `ClientParams` retry policy (3 attempts, +2 s each).
    pub fn livekit(mut self) -> Self {
        self.attempts = 3;
        self.backoff = Duration::from_secs(2);
        self
    }
}

/// A served method's identity and routing.
#[derive(Clone)]
pub struct Method {
    pub service: &'static str,
    pub method: &'static str,
    pub topic: Vec<String>,
    /// one server of many handles each request
    pub queue: bool,
    pub require_claim: bool,
}

/// A request delivered to a handler.
pub struct Incoming {
    pub request: Bytes,
    pub client_id: String,
    pub metadata: HashMap<String, String>,
    pub deadline: Instant,
}

pub type HandlerFuture = Pin<Box<dyn Future<Output = Result<Vec<u8>, Error>>>>;
/// Handles a request (raw protobuf in, raw protobuf out).
pub type Handler = Rc<dyn Fn(Incoming) -> HandlerFuture>;
/// Bid for a request: `< 0` declines, higher wins.
pub type Affinity = Rc<dyn Fn(&[u8]) -> f32>;

pub(crate) struct Served {
    m: Method,
    handler: Handler,
    affinity: Option<Affinity>,
}

pub(crate) enum Route {
    /// `Service|clientID|RES`
    Responses,
    /// `Service|clientID|CLAIM`
    Claims,
    /// `Service|Method|topic|REQ`
    Requests(Rc<Served>),
    /// `Service|Method|topic|RCLAIM`
    Grants,
    /// a psrpc subscription (`Service|Method|topic|REQ`): raw message value
    Event(EventFn),
    /// `Service|Method|topic|STR`: stream opens and client → server traffic
    StreamServer(Rc<crate::stream::ServedStream>),
    /// `Service|nodeID|STR`: server → client stream traffic
    StreamClient,
}

pub(crate) struct Pending {
    pub(crate) claims: Option<MTx<List<ClaimRequest>>>,
    pub(crate) responses: MTx<List<Response>>,
}

/// A subscription callback: `(type name, value)`.
type EventFn = Rc<dyn Fn(&str, &[u8])>;
/// Every response of a multi RPC.
pub type MultiResult = Result<Vec<Result<Bytes, Error>>, Error>;

/// Picks the services that use sharded pub/sub (by service name).
type ShardedFn = fn(&str) -> bool;

pub(crate) struct Inner {
    pub(crate) redis: crabkit_redis::Client,
    ps: crabkit_redis::PubSub,
    /// sharded pub/sub (SSUBSCRIBE/SPUBLISH) for the services `sharded` picks
    sharded: Option<(crabkit_redis::PubSub, ShardedFn)>,
    pub(crate) client_id: String,
    pub(crate) server_id: String,
    pub(crate) compress: Compress,
    routes: RefCell<FxHashMap<String, Route>>,
    pub(crate) pending: RefCell<FxHashMap<String, Pending>>,
    /// server side: request id → grant
    pub(crate) grants: RefCell<FxHashMap<String, crossfire::oneshot::TxOneshot<String>>>,
    /// services whose response/claim channels this client listens on
    client_services: RefCell<rustc_hash::FxHashSet<&'static str>>,
    /// services whose client stream channel this client listens on
    pub(crate) stream_services: RefCell<rustc_hash::FxHashSet<&'static str>>,
    /// open streams (either side) by stream id
    pub(crate) streams: RefCell<FxHashMap<String, Rc<crate::stream::StreamState>>>,
    pub(crate) closed: Cell<bool>,
}

impl Inner {
    /// Whether `channel` belongs to a sharded service (channels start with
    /// the service name, which needs no escaping).
    fn sharded_channel(&self, channel: &str) -> bool {
        self.sharded.as_ref().is_some_and(|(_, f)| f(channel.split('|').next().unwrap_or("")))
    }

    fn pubsub_for(&self, channel: &str) -> &crabkit_redis::PubSub {
        match &self.sharded {
            Some((ps, _)) if self.sharded_channel(channel) => ps,
            _ => &self.ps,
        }
    }

    async fn publish(&self, channel: &str, payload: &[u8]) -> Result<(), Error> {
        let r = if self.sharded_channel(channel) {
            self.redis.spublish(channel, payload).await
        } else {
            self.redis.publish(channel, payload).await
        };
        r.map_err(Error::from)
    }
}

/// Shard-local psrpc bus over Redis (cheap to clone).
#[derive(Clone)]
pub struct Bus {
    pub(crate) inner: Rc<Inner>,
}

impl Bus {
    /// Start the bus on the current runtime. `node_id` is used as both the
    /// client and the server id (LiveKit does the same for node-addressed RPCs).
    pub fn new(redis: crabkit_redis::Client, node_id: Option<&str>, compress: Compress) -> Self {
        Self::with_sharding(redis, node_id, compress, None)
    }

    /// Like [`new`](Self::new), but the services for which `sharded(service)`
    /// is true use Redis sharded pub/sub: on Redis Cluster their messages go
    /// only to the shard that owns the channel, instead of being broadcast to
    /// every node of the cluster. Both ends of such a service must agree, so
    /// use it only for services no LiveKit component (livekit-server, egress,
    /// ingress, SIP) takes part in.
    pub fn with_sharding(
        redis: crabkit_redis::Client,
        node_id: Option<&str>,
        compress: Compress,
        sharded: Option<fn(&str) -> bool>,
    ) -> Self {
        let (ps, rx) = redis.pubsub();
        let sharded_rx = sharded.map(|f| {
            let (sps, srx) = redis.sharded_pubsub();
            ((sps, f), srx)
        });
        let (sharded, srx) = match sharded_rx {
            Some((s, rx)) => (Some(s), Some(rx)),
            None => (None, None),
        };
        let client_id = node_id.map_or_else(|| crate::new_id("CLI_"), str::to_owned);
        let server_id = node_id.map_or_else(|| crate::new_id("SRV_"), str::to_owned);
        let inner = Rc::new(Inner {
            redis,
            ps,
            sharded,
            client_id,
            server_id,
            compress,
            routes: Default::default(),
            pending: Default::default(),
            grants: Default::default(),
            client_services: Default::default(),
            stream_services: Default::default(),
            streams: Default::default(),
            closed: Cell::new(false),
        });
        tokio::task::spawn_local(dispatch(Rc::downgrade(&inner), rx));
        if let Some(srx) = srx {
            tokio::task::spawn_local(dispatch(Rc::downgrade(&inner), srx));
        }
        Self { inner }
    }

    pub fn client_id(&self) -> &str {
        &self.inner.client_id
    }

    pub fn server_id(&self) -> &str {
        &self.inner.server_id
    }

    pub fn redis(&self) -> &crabkit_redis::Client {
        &self.inner.redis
    }

    pub fn close(&self) {
        self.inner.closed.set(true);
    }

    pub(crate) async fn subscribe(&self, ch: String, route: Route) -> Result<(), Error> {
        self.inner.routes.borrow_mut().insert(ch.clone(), route);
        self.inner.pubsub_for(&ch).subscribe(&ch, SUBSCRIBE_TIMEOUT).await.map_err(|e| Error::new(Code::Unavailable, e.to_string()))
    }

    /// Listen for responses and bids of `service` (once per service).
    pub(crate) async fn ensure_client(&self, service: &'static str) -> Result<(), Error> {
        if self.inner.client_services.borrow().contains(service) {
            return Ok(());
        }
        let id = &self.inner.client_id;
        let res = self.subscribe(channel::client(service, id, "RES"), Route::Responses);
        let claims = self.subscribe(channel::client(service, id, "CLAIM"), Route::Claims);
        let (a, b) = futures_util::join!(res, claims);
        a?;
        b?;
        self.inner.client_services.borrow_mut().insert(service);
        Ok(())
    }

    /// Serve `m`. Replaces any earlier registration of the same channel.
    pub async fn register(&self, m: Method, affinity: Option<Affinity>, handler: Handler) -> Result<(), Error> {
        let topic: Vec<&str> = m.topic.iter().map(String::as_str).collect();
        let req_ch = channel::rpc(m.service, m.method, &topic, "REQ");
        let grant_ch = m.require_claim.then(|| channel::rpc(m.service, m.method, &topic, "RCLAIM"));
        let served = Rc::new(Served { m, handler, affinity });
        if let Some(g) = grant_ch {
            self.subscribe(g, Route::Grants).await?;
        }
        self.subscribe(req_ch, Route::Requests(served)).await
    }

    /// Stop serving `m` on its topic (unary or stream).
    pub fn unregister(&self, m: &Method) {
        let topic: Vec<&str> = m.topic.iter().map(String::as_str).collect();
        for suffix in ["REQ", "RCLAIM", "STR"] {
            let ch = channel::rpc(m.service, m.method, &topic, suffix);
            if self.inner.routes.borrow_mut().remove(&ch).is_some() {
                self.inner.pubsub_for(&ch).unsubscribe(&ch);
            }
        }
    }

    /// Join a psrpc subscription (`client.Join`): `f(type_name, value)` for
    /// every message published on the method's channel.
    pub async fn subscribe_event(
        &self,
        service: &'static str,
        method: &'static str,
        topic: &[&str],
        f: EventFn,
    ) -> Result<(), Error> {
        self.subscribe(channel::rpc(service, method, topic, "REQ"), Route::Event(f)).await
    }

    /// Publish to a psrpc subscription (`server.Publish`) a message of
    /// protobuf type `type_name` (e.g. `google.protobuf.Empty`).
    pub async fn publish_event(
        &self,
        service: &'static str,
        method: &'static str,
        topic: &[&str],
        type_name: &str,
        value: &[u8],
    ) -> Result<(), Error> {
        let payload = wire::encode_raw(type_name, value, &format!("{method}.REQ"), &self.inner.compress);
        self.inner.publish(&channel::rpc(service, method, topic, "REQ"), &payload).await
    }

    pub(crate) async fn publish<M: Message + Name>(&self, ch: &str, local: &str, msg: &M) -> Result<(), Error> {
        let payload = wire::encode(msg, local, &self.inner.compress);
        self.inner.publish(ch, &payload).await
    }

    /// A single-server request, retried per `opts`.
    pub async fn request(
        &self,
        service: &'static str,
        method: &'static str,
        topic: &[&str],
        req: &[u8],
        opts: &RequestOpts,
    ) -> Result<Bytes, Error> {
        let mut outer = 1;
        loop {
            let mut timeout = opts.timeout;
            let mut attempt = 1;
            let err = loop {
                match self.request_once(service, method, topic, req, opts, timeout).await {
                    Ok(r) => return Ok(r),
                    Err(e) => {
                        let retry = e.is_timeout_like() || (opts.retry_exhausted && e.code == Code::ResourceExhausted);
                        if !retry || attempt >= opts.attempts {
                            break e;
                        }
                        if opts.retry_wait > Duration::ZERO {
                            let w = opts.retry_wait.mul_f64(f64::from(1u32 << (attempt - 1).min(16)) * (1.0 + fastrand::f64()));
                            tokio::time::sleep(w).await;
                        }
                        timeout = if opts.double_timeout { timeout * 2 } else { timeout + opts.backoff };
                        attempt += 1;
                    }
                }
            };
            if !err.is_timeout_like() || outer >= opts.outer_attempts {
                return Err(err);
            }
            outer += 1;
        }
    }

    async fn request_once(
        &self,
        service: &'static str,
        method: &'static str,
        topic: &[&str],
        req: &[u8],
        opts: &RequestOpts,
        timeout: Duration,
    ) -> Result<Bytes, Error> {
        if self.inner.closed.get() {
            return Err(Error::new(Code::Canceled, "client is closed"));
        }
        self.ensure_client(service).await?;
        let request_id = crate::new_id("REQ_");
        let now = crate::unix_nanos();
        let ir = Request {
            request_id: request_id.clone(),
            client_id: self.inner.client_id.clone(),
            sent_at: now,
            expiry: now + timeout.as_nanos() as i64,
            multi: false,
            raw_request: Bytes::copy_from_slice(req),
            metadata: opts.metadata.clone(),
            ..Default::default()
        };
        let (claim_tx, claim_rx) = crossfire::mpsc::unbounded_async::<ClaimRequest>();
        let (res_tx, res_rx) = crossfire::mpsc::unbounded_async::<Response>();
        self.inner.pending.borrow_mut().insert(
            request_id.clone(),
            Pending { claims: opts.require_claim.then_some(claim_tx), responses: res_tx },
        );
        let _guard = PendingGuard(&self.inner, &request_id);
        let started = Instant::now();
        let deadline = started + timeout;

        let local = format!("{method}.REQ");
        self.publish(&channel::rpc(service, method, topic, "REQ"), &local, &ir).await?;

        let mut early: Option<Response> = None;
        if opts.require_claim {
            match select_server(&claim_rx, &res_rx, &opts.selection, deadline).await? {
                Selected::Server(server_id) => {
                    let grant = ClaimResponse { request_id: request_id.clone(), server_id };
                    self.publish(&channel::rpc(service, method, topic, "RCLAIM"), &format!("{method}.RCLAIM"), &grant)
                        .await?;
                }
                Selected::Response(r) => early = Some(r),
            }
        }
        let res = match early {
            Some(r) => r,
            None => {
                let wait = res_rx.recv().fuse();
                let t = tokio::time::sleep(deadline.saturating_duration_since(Instant::now())).fuse();
                futures_util::pin_mut!(wait, t);
                futures_util::select_biased! {
                    r = wait => r.map_err(|_| Error::new(Code::Canceled, "client is closed"))?,
                    _ = t => return Err(Error::timed_out()),
                }
            }
        };
        if !res.error.is_empty() || !res.code.is_empty() {
            let mut e = Error::new(Code::parse(&res.code), res.error);
            e.details = res.error_details;
            return Err(e);
        }
        Ok(res.raw_response)
    }

    /// A request answered by every server (psrpc multi RPC): all responses
    /// that arrive within `timeout`.
    pub async fn request_multi(
        &self,
        service: &'static str,
        method: &'static str,
        topic: &[&str],
        req: &[u8],
        timeout: Duration,
    ) -> MultiResult {
        self.request_multi_settle(service, method, topic, req, timeout, None).await
    }

    /// Like [`request_multi`](Self::request_multi), but return once no
    /// further response arrived for `settle` after the last one (psrpc callers
    /// consume a multi response stream incrementally).
    pub async fn request_multi_settle(
        &self,
        service: &'static str,
        method: &'static str,
        topic: &[&str],
        req: &[u8],
        timeout: Duration,
        settle: Option<Duration>,
    ) -> MultiResult {
        self.ensure_client(service).await?;
        let request_id = crate::new_id("REQ_");
        let now = crate::unix_nanos();
        let ir = Request {
            request_id: request_id.clone(),
            client_id: self.inner.client_id.clone(),
            sent_at: now,
            expiry: now + timeout.as_nanos() as i64,
            multi: true,
            raw_request: Bytes::copy_from_slice(req),
            ..Default::default()
        };
        let (res_tx, res_rx) = crossfire::mpsc::unbounded_async::<Response>();
        self.inner.pending.borrow_mut().insert(request_id.clone(), Pending { claims: None, responses: res_tx });
        let _guard = PendingGuard(&self.inner, &request_id);
        self.publish(&channel::rpc(service, method, topic, "REQ"), &format!("{method}.REQ"), &ir).await?;
        let deadline = Instant::now() + timeout;
        let mut out = Vec::new();
        loop {
            let until = match settle {
                Some(s) if !out.is_empty() => deadline.min(Instant::now() + s),
                _ => deadline,
            };
            let wait = res_rx.recv().fuse();
            let t = tokio::time::sleep(until.saturating_duration_since(Instant::now())).fuse();
            futures_util::pin_mut!(wait, t);
            futures_util::select_biased! {
                r = wait => match r {
                    Ok(res) if res.error.is_empty() && res.code.is_empty() => out.push(Ok(res.raw_response)),
                    Ok(res) => out.push(Err(Error::new(Code::parse(&res.code), res.error))),
                    Err(_) => break,
                },
                _ = t => break,
            }
        }
        Ok(out)
    }
}

pub(crate) struct PendingGuard<'a>(pub(crate) &'a Rc<Inner>, pub(crate) &'a str);

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        self.0.pending.borrow_mut().remove(self.1);
    }
}

pub(crate) enum Selected {
    Server(String),
    Response(Response),
}

/// psrpc's `selectServerUntil` (without a custom selection function).
pub(crate) async fn select_server(
    claims: &AsyncRx<List<ClaimRequest>>,
    responses: &AsyncRx<List<Response>>,
    o: &Selection,
    deadline: Instant,
) -> Result<Selected, Error> {
    let started = Instant::now();
    let mut until = if o.affinity_timeout > Duration::ZERO { (started + o.affinity_timeout).min(deadline) } else { deadline };
    let mut best: Option<(String, f32)> = None;
    let mut shorted = false;
    let mut count = 0usize;
    let mut res_err: Option<Error> = None;
    loop {
        let c = claims.recv().fuse();
        let r = responses.recv().fuse();
        let t = tokio::time::sleep(until.saturating_duration_since(Instant::now())).fuse();
        futures_util::pin_mut!(c, r, t);
        futures_util::select_biased! {
            claim = c => {
                let Ok(claim) = claim else { return Err(Error::new(Code::Canceled, "client is closed")) };
                count += 1;
                if o.min_affinity <= 0.0 || claim.affinity >= o.min_affinity {
                    if o.accept_first || (o.max_affinity > 0.0 && claim.affinity >= o.max_affinity) {
                        return Ok(Selected::Server(claim.server_id));
                    }
                    if best.as_ref().is_none_or(|(_, a)| claim.affinity > *a) {
                        best = Some((claim.server_id, claim.affinity));
                    }
                    if o.short_circuit > Duration::ZERO && !shorted {
                        shorted = true;
                        until = until.min(Instant::now() + o.short_circuit);
                    }
                }
            }
            res = r => {
                let Ok(res) = res else { return Err(Error::new(Code::Canceled, "client is closed")) };
                if res.error.is_empty() && res.code.is_empty() {
                    return Ok(Selected::Response(res));
                }
                // an early error may yet be outbid
                res_err = Some(Error::new(Code::parse(&res.code), res.error));
            }
            _ = t => {
                return match (best, res_err) {
                    (Some((id, _)), _) => Ok(Selected::Server(id)),
                    (None, Some(e)) => Err(e),
                    (None, None) if count > 0 => {
                        Err(Error::new(Code::Unavailable, format!("no servers available (received {count} responses)")))
                    }
                    (None, None) => Err(Error::no_response()),
                };
            }
        }
    }
}

async fn dispatch(inner: std::rc::Weak<Inner>, rx: AsyncRx<List<crabkit_redis::Message>>) {
    while let Ok(msg) = rx.recv().await {
        let Some(inner) = inner.upgrade() else { return };
        let Ok(ch) = std::str::from_utf8(&msg.channel) else { continue };
        let routes = inner.routes.borrow();
        let Some(route) = routes.get(ch) else { continue };
        match route {
            Route::Responses => {
                if let Some(res) = wire::decode::<Response>(&msg.payload, &inner.compress)
                    && let Some(p) = inner.pending.borrow().get(&res.request_id) {
                        let _ = p.responses.send(res);
                    }
            }
            Route::Claims => {
                if let Some(c) = wire::decode::<ClaimRequest>(&msg.payload, &inner.compress)
                    && let Some(tx) = inner.pending.borrow().get(&c.request_id).and_then(|p| p.claims.as_ref()) {
                        let _ = tx.send(c);
                    }
            }
            Route::Grants => {
                if let Some(g) = wire::decode::<ClaimResponse>(&msg.payload, &inner.compress)
                    && let Some(tx) = inner.grants.borrow_mut().remove(&g.request_id) {
                        tx.send(g.server_id);
                    }
            }
            Route::Event(f) => {
                if let Some((name, value)) = wire::decode_raw(&msg.payload, &inner.compress) {
                    f(&name, &value);
                }
            }
            Route::Requests(served) => {
                let served = served.clone();
                drop(routes);
                tokio::task::spawn_local(serve(inner, served, msg.payload));
            }
            Route::StreamServer(served) => {
                let served = served.clone();
                drop(routes);
                crate::stream::on_server_message(&inner, served, &msg.payload);
            }
            Route::StreamClient => {
                drop(routes);
                crate::stream::on_client_message(&inner, &msg.payload);
            }
        }
    }
}

/// Handle one request message as a server.
async fn serve(inner: Rc<Inner>, s: Rc<Served>, payload: Vec<u8>) {
    if s.m.queue {
        // every subscriber gets the same bytes: the first to lock their hash wins
        let hash = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, &payload);
        let key = base64::engine::general_purpose::STANDARD.encode(hash.as_ref());
        let val = fastrand::u64(..).to_string();
        match inner.redis.set_nx_px(key.as_bytes(), val.as_bytes(), QUEUE_LOCK_MS).await {
            Ok(true) => {}
            Ok(false) => return,
            Err(e) => {
                tracing::debug!("psrpc queue lock: {e}");
                return;
            }
        }
    }
    let Some(req) = wire::decode::<Request>(&payload, &inner.compress) else { return };
    let now = crate::unix_nanos();
    if now >= req.expiry {
        return;
    }
    let deadline = Instant::now() + Duration::from_nanos((req.expiry - now) as u64);
    let bus = Bus { inner: inner.clone() };
    let service = s.m.service;
    if s.m.require_claim {
        let affinity = s.affinity.as_ref().map_or(1.0, |f| f(&req.raw_request));
        if affinity < 0.0 {
            return;
        }
        let (tx, rx) = crossfire::oneshot::oneshot::<String>();
        inner.grants.borrow_mut().insert(req.request_id.clone(), tx);
        let bid = ClaimRequest {
            request_id: req.request_id.clone(),
            server_id: inner.server_id.clone(),
            affinity,
            ..Default::default()
        };
        if bus.publish(&channel::client(service, &req.client_id, "CLAIM"), "", &bid).await.is_err() {
            inner.grants.borrow_mut().remove(&req.request_id);
            return;
        }
        let wait = rx.recv_async().fuse();
        let t = tokio::time::sleep(deadline.saturating_duration_since(Instant::now())).fuse();
        futures_util::pin_mut!(wait, t);
        let granted = futures_util::select_biased! {
            g = wait => g.ok(),
            _ = t => None,
        };
        inner.grants.borrow_mut().remove(&req.request_id);
        if granted.as_deref() != Some(inner.server_id.as_str()) {
            return;
        }
    }
    let incoming = Incoming {
        request: req.raw_request.clone(),
        client_id: req.client_id.clone(),
        metadata: req.metadata.clone(),
        deadline,
    };
    let result = (s.handler)(incoming).await;
    let mut res = Response {
        request_id: req.request_id.clone(),
        server_id: inner.server_id.clone(),
        sent_at: crate::unix_nanos(),
        ..Default::default()
    };
    match result {
        Ok(b) => res.raw_response = b.into(),
        Err(e) => {
            res.error = e.msg;
            res.code = e.code.as_str().to_owned();
            res.error_details = e.details;
        }
    }
    if let Err(e) = bus.publish(&channel::client(service, &req.client_id, "RES"), "", &res).await {
        tracing::warn!(service, method = s.m.method, "psrpc response failed: {e}");
    }
}
