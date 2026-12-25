//! Webhook delivery, wire-compatible with livekit-server:
//! `POST <url>` with protojson (camelCase, defaults omitted) body,
//! `Content-Type: application/webhook+json`, and a bare-JWT `Authorization`
//! header whose `sha256` claim is the base64 SHA-256 of the body.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use base64::Engine;
use crabkit_auth::{AccessToken, ClaimGrants};
use crabkit_proto::WebhookEvent;
use crossfire::mpsc::List;
use crossfire::{AsyncRx, MTx};

const CONTENT_TYPE: &str = "application/webhook+json";
const TOKEN_TTL: Duration = Duration::from_secs(5 * 60);
const ATTEMPTS: u32 = 3;
/// One delivery attempt, connect to response.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// Events waiting in the node-wide queue before new ones are dropped.
const MAX_QUEUED: usize = 10_000;
/// Signed events waiting for one URL. Each URL is delivered by its own task,
/// in order, so one slow or dead endpoint does not hold up the others.
const PER_URL_QUEUE: usize = 1_000;

/// Events dropped because a queue was full (exported as a metric).
pub static DROPPED: AtomicU64 = AtomicU64::new(0);
/// Deliveries that failed after every attempt.
pub static FAILED: AtomicU64 = AtomicU64::new(0);

#[derive(Clone)]
pub struct WebhookConfig {
    pub urls: Vec<String>,
    pub api_key: String,
    pub api_secret: String,
}

/// A per-event destination besides the configured URLs (LiveKit
/// `WithExtraWebhooks`, e.g. an egress request's `webhooks`).
#[derive(Clone, Debug)]
pub struct ExtraWebhook {
    pub url: String,
    pub api_key: String,
    pub api_secret: String,
}

struct Queued {
    ev: WebhookEvent,
    extra: Vec<ExtraWebhook>,
}

/// Cloneable, `Send` handle used by every shard to queue events.
#[derive(Clone)]
pub struct Notifier {
    tx: MTx<List<Queued>>,
    queued: Arc<AtomicUsize>,
}

impl Notifier {
    pub fn notify(&self, ev: WebhookEvent) {
        self.push(Queued { ev, extra: Vec::new() });
    }

    /// Also deliver to `extra` (each signed with its own key).
    pub fn notify_with(&self, ev: WebhookEvent, extra: Vec<ExtraWebhook>) {
        self.push(Queued { ev, extra });
    }

    fn push(&self, q: Queued) {
        // bounded: an unreachable endpoint must not grow memory without limit
        if self.queued.fetch_add(1, Ordering::AcqRel) >= MAX_QUEUED {
            self.queued.fetch_sub(1, Ordering::AcqRel);
            if DROPPED.fetch_add(1, Ordering::Relaxed).is_multiple_of(1000) {
                tracing::warn!(event = %q.ev.event, "webhook queue full, dropping events");
            }
            return;
        }
        if self.tx.send(q).is_err() {
            self.queued.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Events waiting to be signed and dispatched.
    pub fn queued(&self) -> usize {
        self.queued.load(Ordering::Acquire)
    }
}

/// Receiving end of the notifier queue; hand it to [`run_worker`].
pub struct Queue(AsyncRx<List<Queued>>, Arc<AtomicUsize>);

/// Create the notifier handle and its queue.
pub fn channel() -> (Notifier, Queue) {
    let (tx, rx) = crossfire::mpsc::unbounded_async::<Queued>();
    let queued = Arc::new(AtomicUsize::new(0));
    (Notifier { tx, queued: queued.clone() }, Queue(rx, queued))
}

/// Deliver queued events (in order per URL). Run on the control runtime.
pub async fn run_worker(cfg: WebhookConfig, queue: Queue) {
    worker(cfg, queue.0, queue.1).await
}

/// Body + Authorization header value for one event.
pub fn sign(cfg: &WebhookConfig, ev: &WebhookEvent) -> Option<(Vec<u8>, String)> {
    let body = crabkit_protojson::to_vec(ev, crabkit_protojson::Style::Compact).ok()?;
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, &body);
    let sha = base64::engine::general_purpose::STANDARD.encode(digest.as_ref());
    let token = AccessToken::new(&cfg.api_key, &cfg.api_secret)
        .ttl(TOKEN_TTL)
        .grants(ClaimGrants { sha256: sha, ..Default::default() })
        .to_jwt();
    Some((body, token))
}

/// rustls needs a process-wide crypto provider; use aws-lc-rs (already used
/// for DTLS and JWTs). Idempotent.
pub fn install_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

/// One signed event for one URL.
struct Signed {
    body: Arc<Vec<u8>>,
    token: Arc<String>,
    event: Arc<String>,
}

async fn worker(cfg: WebhookConfig, rx: AsyncRx<List<Queued>>, queued: Arc<AtomicUsize>) {
    install_crypto_provider();
    let mut client: Option<Arc<reqwest::Client>> = None;
    // per-URL delivery tasks, started with the client
    let mut lanes: Vec<(String, crossfire::AsyncTx<crossfire::spsc::Array<Signed>>)> = Vec::new();
    while let Ok(Queued { ev, extra }) = rx.recv().await {
        queued.fetch_sub(1, Ordering::AcqRel);
        if cfg.urls.is_empty() && extra.is_empty() {
            continue;
        }
        if client.is_none() {
            match reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build() {
                Ok(c) => {
                    let c = Arc::new(c);
                    for url in &cfg.urls {
                        let (tx, rx) = crossfire::spsc::bounded_async::<Signed>(PER_URL_QUEUE);
                        tokio::spawn(lane(c.clone(), url.clone(), rx));
                        lanes.push((url.clone(), tx));
                    }
                    client = Some(c);
                }
                Err(e) => {
                    tracing::error!("webhook client: {e}");
                    continue;
                }
            }
        }
        let client = client.as_ref().expect("built above");
        if !cfg.urls.is_empty()
            && let Some((body, token)) = sign(&cfg, &ev)
        {
            let (body, token, event) = (Arc::new(body), Arc::new(token), Arc::new(ev.event.clone()));
            for (url, tx) in &lanes {
                let s = Signed { body: body.clone(), token: token.clone(), event: event.clone() };
                if tx.try_send(s).is_err() && DROPPED.fetch_add(1, Ordering::Relaxed).is_multiple_of(100) {
                    tracing::warn!(url, event = %ev.event, "webhook endpoint backlogged, dropping events");
                }
            }
        }
        for x in &extra {
            let c = WebhookConfig { urls: Vec::new(), api_key: x.api_key.clone(), api_secret: x.api_secret.clone() };
            if let Some((body, token)) = sign(&c, &ev) {
                let (client, url, event) = (client.clone(), x.url.clone(), ev.event.clone());
                tokio::spawn(async move { deliver(&client, &url, &body, &token, &event).await });
            }
        }
    }
}

/// Deliver one URL's events in order.
async fn lane(client: Arc<reqwest::Client>, url: String, rx: crossfire::AsyncRx<crossfire::spsc::Array<Signed>>) {
    while let Ok(s) = rx.recv().await {
        deliver(&client, &url, &s.body, &s.token, &s.event).await;
    }
}

async fn deliver(client: &reqwest::Client, url: &str, body: &[u8], token: &str, event: &str) {
    for attempt in 0..ATTEMPTS {
        let res = match tokio::time::timeout(REQUEST_TIMEOUT, post(client, url, body, token)).await {
            Ok(r) => r,
            Err(_) => Err("timed out".into()),
        };
        match res {
            Ok(()) => return,
            Err(e) => {
                tracing::warn!(url, event, attempt, "webhook failed: {e}");
                if attempt + 1 < ATTEMPTS {
                    tokio::time::sleep(Duration::from_millis(250 << attempt)).await;
                }
            }
        }
    }
    FAILED.fetch_add(1, Ordering::Relaxed);
}

async fn post(client: &reqwest::Client, url: &str, body: &[u8], token: &str) -> Result<(), String> {
    let resp = client
        .post(url)
        .header("content-type", CONTENT_TYPE)
        .header("authorization", token)
        .header("user-agent", "LiveKit")
        .body(body.to_vec())
        .send()
        .await
        .map_err(|e| e.to_string())?;
    let status = resp.status();
    if status.is_success() { Ok(()) } else { Err(format!("status {status}")) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signature_matches_body() {
        let cfg = WebhookConfig { urls: vec![], api_key: "k".into(), api_secret: "s".into() };
        let ev = WebhookEvent { event: "room_started".into(), ..Default::default() };
        let (body, token) = sign(&cfg, &ev).unwrap();
        let keys = std::collections::HashMap::from([("k".to_owned(), crabkit_auth::VerificationKey::secret("s"))]);
        let v = crabkit_auth::verify_token(&token, &keys).unwrap();
        let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, &body);
        assert_eq!(v.grants.sha256, base64::engine::general_purpose::STANDARD.encode(digest.as_ref()));
        assert!(String::from_utf8(body).unwrap().contains("\"event\":\"room_started\""));
    }
}
