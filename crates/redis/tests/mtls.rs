//! Run the live case with e2e/run-valkey-mtls.sh.
use crabkit_config::{Config, RedisTls};
use crabkit_redis::{Client, Options};
use std::time::Duration;

#[tokio::test]
async fn reject_incomplete_credentials_and_insecure_mode() {
    for tls in [
        RedisTls { enabled: true, client_cert_file: "client.pem".into(), ..Default::default() },
        RedisTls { enabled: true, client_key_file: "key.pem".into(), ..Default::default() },
        RedisTls { enabled: true, insecure: true, ..Default::default() },
    ] {
        let options = Options { tls, ..Default::default() };
        assert!(matches!(Client::connect(options).await, Err(crabkit_redis::Error::Tls(_))));
    }
}

async fn roundtrip(opts: Options) {
    let c = Client::connect(opts).await.unwrap();
    c.hset("mtls", "session", b"active").await.unwrap();
    assert_eq!(c.hget("mtls", "session").await.unwrap().unwrap(), b"active");
    let (sub, messages) = c.pubsub();
    let wait = Duration::from_secs(3);
    sub.subscribe("updates", wait).await.unwrap();
    c.publish("updates", b"event").await.unwrap();
    let msg = tokio::time::timeout(wait, messages.recv()).await.unwrap().unwrap();
    assert_eq!(msg.payload, b"event");
}

#[tokio::test]
#[ignore = "requires a private Valkey instance and test certificates"]
async fn valkey_requires_mutual_tls() {
    let dir = std::env::var("VALKEY_CERT_DIR").unwrap();
    let port = std::env::var("VALKEY_TLS_PORT").unwrap();
    let opts = Config::from_yaml(&format!(
        r#"
redis:
  address: "127.0.0.1:{port}"
  tls:
    enabled: true
    server_name: valkey.test
    ca_cert_file: "{dir}/ca.crt"
    client_cert_file: "{dir}/client.crt"
    client_key_file: "{dir}/client.key"
"#
    ))
    .unwrap()
    .redis;
    roundtrip(opts.clone()).await;
    let mut by_host = opts.clone();
    by_host.address = format!("localhost:{port}");
    by_host.tls.server_name.clear();
    roundtrip(by_host).await;
    for case in ["missing identity", "wrong CA", "wrong name", "IP mismatch", "plaintext"] {
        let mut bad = opts.clone();
        let tls = &mut bad.tls;
        match case {
            "missing identity" => {
                tls.client_cert_file.clear();
                tls.client_key_file.clear();
            }
            "wrong CA" => tls.ca_cert_file = format!("{dir}/other.crt"),
            "wrong name" => tls.server_name = "wrong.test".into(),
            "IP mismatch" => tls.server_name.clear(),
            _ => bad.tls = RedisTls::default(),
        }
        if let Ok(c) = Client::connect(bad).await {
            assert!(c.cmd(&[b"PING"]).await.is_err(), "unexpected success for {case}");
        }
    }
}
