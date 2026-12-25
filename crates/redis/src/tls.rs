//! Verified Redis transports. redis-rs handles TLS for ordinary endpoints,
//! including nodes discovered by Sentinel and Cluster. An explicit server
//! name needs a separate dial address, so supply redis-rs a rustls stream.

use std::{sync::Arc, time::Duration};

use redis::{
    ClientTlsConfig, ConnectionAddr, ConnectionInfo, RedisConnectionInfo, TlsCertificates,
    aio::{MultiplexedConnection, PubSub},
};
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
};
use tokio::{net::TcpStream, sync::watch, time::timeout};
use tokio_rustls::{TlsConnector, client::TlsStream};

use crate::{Backend, CONNECT, Error, Options, RESPONSE};

fn invalid(err: impl std::fmt::Display) -> Error {
    Error::Tls(err.to_string())
}

pub(super) fn load(opts: &Options) -> Result<Option<TlsCertificates>, Error> {
    let tls = &opts.tls;
    if !tls.enabled {
        return Ok(opts.use_tls.then_some(TlsCertificates { client_tls: None, root_cert: None }));
    };
    if tls.insecure {
        return Err(invalid("redis.tls.insecure is unsupported, configure a trusted CA"));
    }
    if !tls.server_name.is_empty()
        && (!opts.cluster_addresses.is_empty()
            || !opts.sentinel_addresses.is_empty()
            || !opts.sentinel_master_name.is_empty())
    {
        return Err(invalid(
            "redis.tls.server_name requires a standalone endpoint. Cluster and Sentinel verify each advertised host",
        ));
    }
    let read =
        |key: &str, path: &str| std::fs::read(path).map_err(|e| invalid(format!("cannot read redis.tls.{key}: {e}")));
    let root_cert = if tls.ca_cert_file.is_empty() { None } else { Some(read("ca_cert_file", &tls.ca_cert_file)?) };
    let client_tls = match (tls.client_cert_file.is_empty(), tls.client_key_file.is_empty()) {
        (true, true) => None,
        (false, false) => Some(ClientTlsConfig {
            client_cert: read("client_cert_file", &tls.client_cert_file)?,
            client_key: read("client_key_file", &tls.client_key_file)?,
        }),
        _ => return Err(invalid("client_cert_file and client_key_file must be set together")),
    };
    Ok(Some(TlsCertificates { root_cert, client_tls }))
}

pub(super) fn transport(info: ConnectionInfo, enabled: bool) -> ConnectionInfo {
    if enabled && let ConnectionAddr::Tcp(host, port) = info.addr() {
        let addr = ConnectionAddr::TcpTls { host: host.clone(), port: *port, insecure: false, tls_params: None };
        return info.set_addr(addr);
    }
    info
}

pub(super) struct Endpoint {
    addr: String,
    name: ServerName<'static>,
    connector: TlsConnector,
    settings: RedisConnectionInfo,
}

impl Endpoint {
    pub fn new(addr: &str, name: &str, settings: RedisConnectionInfo, certs: &TlsCertificates) -> Result<Self, Error> {
        let name = ServerName::try_from(name.to_owned()).map_err(invalid)?;
        let mut roots = RootCertStore::empty();
        match &certs.root_cert {
            Some(pem) => {
                for cert in CertificateDer::pem_slice_iter(pem) {
                    roots.add(cert.map_err(invalid)?).map_err(invalid)?;
                }
            }
            None => {
                roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
            }
        }
        if roots.is_empty() {
            return Err(invalid("no trusted CA certificates"));
        }
        let builder = ClientConfig::builder().with_root_certificates(roots);
        let config = match &certs.client_tls {
            Some(pair) => {
                let chain = CertificateDer::pem_slice_iter(&pair.client_cert)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(invalid)?;
                let key = PrivateKeyDer::from_pem_slice(&pair.client_key).map_err(invalid)?;
                builder.with_client_auth_cert(chain, key).map_err(invalid)?
            }
            None => builder.with_no_client_auth(),
        };
        Ok(Self { addr: addr.to_owned(), name, connector: TlsConnector::from(Arc::new(config)), settings })
    }

    async fn stream(&self) -> Result<TlsStream<TcpStream>, Error> {
        let tcp = TcpStream::connect(&self.addr).await.map_err(invalid)?;
        tcp.set_nodelay(true).map_err(invalid)?;
        self.connector.connect(self.name.clone(), tcp).await.map_err(invalid)
    }

    pub async fn pubsub(&self) -> Result<PubSub, Error> {
        Ok(PubSub::new(&self.settings, self.stream().await?).await?)
    }

    async fn open(&self) -> Result<(MultiplexedConnection, futures_util::future::BoxFuture<'static, ()>), Error> {
        let config = redis::AsyncConnectionConfig::new().set_response_timeout(Some(RESPONSE));
        let (mut commands, driver) =
            MultiplexedConnection::new_with_config(&self.settings, self.stream().await?, config).await?;
        // A TLS 1.3 peer can reject a client certificate after the local
        // handshake completes. Confirm the transport before publishing it.
        let mut driver = Box::pin(driver);
        let ping = redis::cmd("PING");
        tokio::select! {
            _ = &mut driver => return Err(invalid("connection closed before PONG")),
            pong = ping.query_async::<String>(&mut commands) => { pong?; }
        }
        Ok((commands, driver))
    }

    pub async fn start(self) -> Result<watch::Receiver<Backend>, Error> {
        let endpoint = Arc::new(self);
        let (commands, mut driver) = timeout(CONNECT, endpoint.open()).await??;
        let (tx, rx) = watch::channel(Backend::Named(endpoint.clone(), commands));
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = tx.closed() => return,
                    _ = driver => {}
                }
                let mut delay = Duration::from_millis(100);
                loop {
                    tokio::select! {
                        _ = tx.closed() => return,
                        _ = tokio::time::sleep(delay) => {}
                    }
                    if let Ok(Ok((commands, next))) = timeout(CONNECT, endpoint.open()).await {
                        tx.send_replace(Backend::Named(endpoint.clone(), commands));
                        driver = next;
                        break;
                    }
                    delay = (delay * 2).min(Duration::from_secs(5));
                }
            }
        });
        Ok(rx)
    }
}
