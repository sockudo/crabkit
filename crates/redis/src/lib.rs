//! Redis commands use redis-rs multiplexing and cluster routing. Connections
//! are created on the control runtime and cloned by the media shards.
mod pubsub;
mod slot;
mod tls;
mod value;

use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use redis::cluster::ClusterClientBuilder;
use redis::cluster_async::ClusterConnection;
use redis::sentinel::{SentinelClientBuilder, SentinelServerType};
use redis::{ConnectionInfo, IntoConnectionInfo, ProtocolVersion, RedisConnectionInfo};
use std::sync::{Arc, atomic::Ordering};
use std::time::Duration;
use tokio::{runtime::Handle, sync::watch, time::timeout};

pub use pubsub::{Message, PubSub};
pub use slot::hash_slot;
pub use value::Value;

const CONNECT: Duration = Duration::from_secs(3);
const RESPONSE: Duration = Duration::from_secs(2);

/// Commands that failed on a connection error or timeout (all clients).
pub static CONNECTION_ERRORS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Pub/sub messages dropped because a receiver fell more than a high-water
/// mark behind (stalled consumer), across all subscriptions (classic and
/// sharded).
pub static PUBSUB_DROPPED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[derive(Debug, thiserror::Error, Clone)]
pub enum Error {
    #[error("redis connection unavailable: {0}")]
    Connection(String),
    #[error("redis error: {0}")]
    Server(String),
    #[error("redis TLS: {0}")]
    Tls(String),
    #[error("unexpected redis reply")]
    Unexpected,
}

pub use crabkit_config::RedisConfig as Options;

struct Settings {
    opts: Options,
    certs: Option<redis::TlsCertificates>,
}

impl std::ops::Deref for Settings {
    type Target = Options;
    fn deref(&self) -> &Options {
        &self.opts
    }
}

impl From<redis::RedisError> for Error {
    fn from(err: redis::RedisError) -> Self {
        if err.is_io_error() || err.is_timeout() || err.is_connection_dropped() {
            Self::Connection(err.to_string())
        } else {
            Self::Server(err.to_string())
        }
    }
}

impl From<tokio::time::error::Elapsed> for Error {
    fn from(_: tokio::time::error::Elapsed) -> Self {
        Self::Connection("Redis operation timed out".into())
    }
}

fn settings(user: &str, password: &str, db: u32) -> RedisConnectionInfo {
    let mut info = RedisConnectionInfo::default().set_protocol(ProtocolVersion::RESP2).set_db(i64::from(db));
    if !user.is_empty() {
        info = info.set_username(user);
    }
    if !password.is_empty() {
        info = info.set_password(password);
    }
    info
}

fn address(addr: &str, settings: RedisConnectionInfo) -> Result<ConnectionInfo, Error> {
    let (host, port) = addr.rsplit_once(':').ok_or(Error::Unexpected)?;
    let port: u16 = port.parse().map_err(|_| Error::Unexpected)?;
    let host = host.strip_prefix('[').and_then(|h| h.strip_suffix(']')).unwrap_or(host);
    Ok((host, port).into_connection_info()?.set_redis_settings(settings))
}

impl Settings {
    fn credentials(&self) -> RedisConnectionInfo {
        settings(&self.username, &self.password, self.db)
    }

    fn cluster(&self) -> Result<ClusterClientBuilder, Error> {
        let nodes = self
            .cluster_addresses
            .iter()
            .map(|addr| address(addr, self.credentials()).map(|info| tls::transport(info, self.certs.is_some())))
            .collect::<Result<Vec<_>, _>>()?;
        let builder = ClusterClientBuilder::new(nodes);
        let builder = match &self.certs {
            Some(certs) => builder.tls(redis::TlsMode::Secure).certs(certs.clone()),
            None => builder,
        };
        Ok(builder
            .connection_timeout(CONNECT)
            .response_timeout(RESPONSE)
            .overall_response_timeout(Some(CONNECT + RESPONSE)))
    }
}

#[derive(Clone)]
enum Backend {
    Single { client: redis::Client, commands: ConnectionManager },
    Cluster(ClusterConnection),
    Named(Arc<tls::Endpoint>, redis::aio::MultiplexedConnection),
}

async fn single(client: redis::Client) -> Result<Backend, Error> {
    let config = ConnectionManagerConfig::new()
        .set_connection_timeout(Some(CONNECT))
        .set_response_timeout(Some(RESPONSE))
        .set_number_of_retries(2);
    let info = client.get_connection_info();
    let v3 = redis::Client::open(
        info.clone().set_redis_settings(info.redis_settings().clone().set_protocol(ProtocolVersion::RESP3)),
    )?;
    let commands = match v3.get_connection_manager_with_config(config.clone()).await {
        Ok(c) => c,
        // Older Redis servers do not support HELLO. Keep the dedicated
        // pub/sub client on RESP2 so it works with both protocol versions.
        Err(err) if !err.is_io_error() => client.get_connection_manager_with_config(config).await?,
        Err(err) => return Err(err.into()),
    };
    Ok(Backend::Single { client, commands })
}

async fn sentinel(opts: &Settings) -> Result<watch::Receiver<Backend>, Error> {
    let nodes = opts
        .sentinel_addresses
        .iter()
        .map(|addr| {
            let info = address(addr, RedisConnectionInfo::default())?;
            Ok::<_, Error>(tls::transport(info, opts.certs.is_some()).addr().clone())
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut builder = SentinelClientBuilder::new(nodes, &opts.sentinel_master_name, SentinelServerType::Master)?
        .set_client_to_redis_db(i64::from(opts.db))
        .set_client_to_redis_protocol(ProtocolVersion::RESP2);
    if !opts.username.is_empty() {
        builder = builder.set_client_to_redis_username(&opts.username);
    }
    if !opts.password.is_empty() {
        builder = builder.set_client_to_redis_password(&opts.password);
    }
    if !opts.sentinel_username.is_empty() {
        builder = builder.set_client_to_sentinel_username(&opts.sentinel_username);
    }
    if !opts.sentinel_password.is_empty() {
        builder = builder.set_client_to_sentinel_password(&opts.sentinel_password);
    }
    if let Some(certs) = &opts.certs {
        builder = builder
            .set_client_to_sentinel_tls_mode(redis::TlsMode::Secure)
            .set_client_to_sentinel_certificates(certs.clone())
            .set_client_to_redis_tls_mode(redis::TlsMode::Secure)
            .set_client_to_redis_certificates(certs.clone());
    }
    let mut sentinel = builder.build()?;
    let first = timeout(CONNECT, sentinel.async_get_client()).await??;
    let mut current = first.get_connection_info().addr().clone();
    let (tx, rx) = watch::channel(single(first).await?);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = tx.closed() => return,
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
            let Ok(Ok(next)) = timeout(RESPONSE, sentinel.async_get_client()).await else {
                continue;
            };
            let addr = next.get_connection_info().addr().clone();
            if addr != current
                && let Ok(Ok(backend)) = timeout(CONNECT, single(next)).await
            {
                tx.send_replace(backend);
                current = addr;
            }
        }
    });
    Ok(rx)
}

#[derive(Clone)]
pub struct Client {
    backend: watch::Receiver<Backend>,
    options: Arc<Settings>,
    control: Handle,
}

impl Client {
    pub async fn connect(opts: Options) -> Result<Self, Error> {
        let tls = tls::load(&opts)?;
        if tls.is_some() {
            let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        }
        let opts = Settings { opts, certs: tls };
        let backend = if !opts.cluster_addresses.is_empty() {
            let client = opts.cluster()?.build()?;
            let mut delay = Duration::from_millis(200);
            let mut attempts = 0;
            let connection = loop {
                attempts += 1;
                match client.get_async_connection().await {
                    Ok(c) => break c,
                    Err(err) if attempts >= 8 => return Err(err.into()),
                    Err(_) => {
                        tokio::time::sleep(delay).await;
                        delay = (delay * 2).min(Duration::from_secs(5));
                    }
                }
            };
            watch::channel(Backend::Cluster(connection)).1
        } else if !opts.sentinel_master_name.is_empty() {
            sentinel(&opts).await?
        } else {
            let info = address(&opts.address, opts.credentials())?;
            if let Some(certs) = &opts.certs
                && opts.tls.enabled
                && !opts.tls.server_name.is_empty()
            {
                let endpoint = tls::Endpoint::new(&opts.address, &opts.tls.server_name, opts.credentials(), certs)?;
                let backend = endpoint.start().await?;
                return Ok(Self { backend, options: Arc::new(opts), control: Handle::current() });
            }
            let client = match &opts.certs {
                Some(certs) => redis::Client::build_with_tls(tls::transport(info, true), certs.clone())?,
                None => redis::Client::open(info)?,
            };
            watch::channel(timeout(CONNECT + RESPONSE, single(client)).await??).1
        };
        Ok(Self { backend, options: Arc::new(opts), control: Handle::current() })
    }

    pub fn pubsub(&self) -> (PubSub, crossfire::AsyncRx<crossfire::mpsc::List<Message>>) {
        PubSub::spawn(self.clone(), false)
    }

    pub fn sharded_pubsub(&self) -> (PubSub, crossfire::AsyncRx<crossfire::mpsc::List<Message>>) {
        PubSub::spawn(self.clone(), !self.options.cluster_addresses.is_empty())
    }

    pub async fn publish(&self, channel: &str, payload: &[u8]) -> Result<(), Error> {
        self.cmd(&[b"PUBLISH", channel.as_bytes(), payload]).await.map(|_| ())
    }

    /// Publish to a sharded channel: `SPUBLISH` routed by the channel's slot
    /// on Redis Cluster, classic `PUBLISH` elsewhere.
    pub async fn spublish(&self, channel: &str, payload: &[u8]) -> Result<(), Error> {
        let verb: &[u8] = if !self.options.cluster_addresses.is_empty() { b"SPUBLISH" } else { b"PUBLISH" };
        self.cmd(&[verb, channel.as_bytes(), payload]).await.map(|_| ())
    }

    /// `SET key value NX PX ms`; `true` if the key was set.
    pub async fn set_nx_px(&self, key: &[u8], value: &[u8], ms: u64) -> Result<bool, Error> {
        let ms = ms.to_string();
        Ok(!matches!(self.cmd(&[b"SET", key, value, b"NX", b"PX", ms.as_bytes()]).await?, Value::Nil))
    }

    pub async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, Error> {
        match self.cmd(&[b"GET", key.as_bytes()]).await? {
            Value::Nil => Ok(None),
            v => v.into_bytes().map(Some).ok_or(Error::Unexpected),
        }
    }

    pub async fn sadd(&self, key: &str, member: &str) -> Result<(), Error> {
        self.cmd(&[b"SADD", key.as_bytes(), member.as_bytes()]).await.map(|_| ())
    }

    pub async fn srem(&self, key: &str, member: &str) -> Result<(), Error> {
        self.cmd(&[b"SREM", key.as_bytes(), member.as_bytes()]).await.map(|_| ())
    }

    pub async fn smembers(&self, key: &str) -> Result<Vec<Vec<u8>>, Error> {
        match self.cmd(&[b"SMEMBERS", key.as_bytes()]).await? {
            Value::Array(v) => Ok(v.into_iter().filter_map(Value::into_bytes).collect()),
            Value::Nil => Ok(Vec::new()),
            _ => Err(Error::Unexpected),
        }
    }

    /// `HMGET`: one entry per field, `None` where missing.
    pub async fn hmget(&self, key: &str, fields: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>, Error> {
        if fields.is_empty() {
            return Ok(Vec::new());
        }
        let mut args: Vec<&[u8]> = Vec::with_capacity(fields.len() + 2);
        args.push(b"HMGET");
        args.push(key.as_bytes());
        args.extend_from_slice(fields);
        match self.cmd(&args).await? {
            Value::Array(v) => Ok(v.into_iter().map(Value::into_bytes).collect()),
            _ => Err(Error::Unexpected),
        }
    }

    /// `EVAL script numkeys keys... args...` (keys must share a slot in a cluster).
    pub async fn eval(&self, script: &str, keys: &[&[u8]], args: &[&[u8]]) -> Result<Value, Error> {
        let n = keys.len().to_string();
        let mut v: Vec<&[u8]> = Vec::with_capacity(3 + keys.len() + args.len());
        v.push(b"EVAL");
        v.push(script.as_bytes());
        v.push(n.as_bytes());
        v.extend_from_slice(keys);
        v.extend_from_slice(args);
        self.cmd(&v).await
    }

    pub async fn cmd(&self, args: &[&[u8]]) -> Result<Value, Error> {
        let mut cmd = redis::Cmd::new();
        for arg in args {
            cmd.arg(*arg);
        }
        let backend = self.backend.borrow().clone();
        let result = timeout(CONNECT + RESPONSE, async {
            match backend {
                Backend::Single { mut commands, .. } => cmd.query_async::<redis::Value>(&mut commands).await,
                Backend::Named(_, mut c) => cmd.query_async::<redis::Value>(&mut c).await,
                Backend::Cluster(mut c) => cmd.query_async::<redis::Value>(&mut c).await,
            }
        })
        .await
        .map_err(Error::from)
        .and_then(|reply| reply.map_err(Error::from));
        if matches!(result, Err(Error::Connection(_))) {
            CONNECTION_ERRORS.fetch_add(1, Ordering::Relaxed);
        }
        result.map(Value::from)
    }

    pub async fn hget(&self, key: &str, field: &str) -> Result<Option<Vec<u8>>, Error> {
        match self.cmd(&[b"HGET", key.as_bytes(), field.as_bytes()]).await? {
            Value::Nil => Ok(None),
            v => v.into_bytes().map(Some).ok_or(Error::Unexpected),
        }
    }

    pub async fn hset(&self, key: &str, field: &str, value: &[u8]) -> Result<(), Error> {
        self.cmd(&[b"HSET", key.as_bytes(), field.as_bytes(), value]).await.map(|_| ())
    }

    /// `true` if the field was created (it did not exist).
    pub async fn hsetnx(&self, key: &str, field: &str, value: &[u8]) -> Result<bool, Error> {
        self.cmd(&[b"HSETNX", key.as_bytes(), field.as_bytes(), value])
            .await?
            .as_int()
            .map(|n| n == 1)
            .ok_or(Error::Unexpected)
    }

    pub async fn hdel(&self, key: &str, field: &str) -> Result<(), Error> {
        self.cmd(&[b"HDEL", key.as_bytes(), field.as_bytes()]).await.map(|_| ())
    }

    pub async fn hgetall(&self, key: &str) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Error> {
        self.cmd(&[b"HGETALL", key.as_bytes()]).await?.into_pairs().ok_or(Error::Unexpected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keyslots_follow_hashtags() {
        assert_eq!(hash_slot(b"{user1000}.following"), hash_slot(b"{user1000}.followers"));
        assert_eq!(hash_slot(b"123456789"), 12739);
    }

    /// Needs a local redis-server on 6379; skipped when unavailable.
    #[tokio::test]
    async fn standalone_resp3_roundtrip() {
        if std::net::TcpStream::connect("127.0.0.1:6379").is_err() {
            return;
        }
        let c = Client::connect(Options { address: "127.0.0.1:6379".into(), ..Default::default() }).await.unwrap();
        c.cmd(&[b"DEL", b"crabkit_test"]).await.unwrap();
        assert!(c.hsetnx("crabkit_test", "a", b"1").await.unwrap());
        assert!(!c.hsetnx("crabkit_test", "a", b"2").await.unwrap());
        assert_eq!(c.hget("crabkit_test", "a").await.unwrap(), Some(b"1".to_vec()));
        // pipelining: concurrent commands share one connection
        let futs: Vec<_> = (0..100)
            .map(|i| {
                let c = c.clone();
                async move { c.hset("crabkit_test", &format!("k{i}"), b"v").await }
            })
            .collect();
        futures_util::future::join_all(futs).await.into_iter().for_each(|r| r.unwrap());
        // RESP3 map reply
        assert_eq!(c.hgetall("crabkit_test").await.unwrap().len(), 101);
        c.cmd(&[b"DEL", b"crabkit_test"]).await.unwrap();
    }
}
