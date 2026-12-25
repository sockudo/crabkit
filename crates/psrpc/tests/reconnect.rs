//! Pub/sub reconnects (its own binary: it kills every pub/sub connection of
//! the local Redis, which would disturb concurrently running tests).

use std::rc::Rc;
use std::time::Duration;

use crabkit_psrpc::{Bus, Method, RequestOpts};

fn redis_up() -> bool {
    std::net::TcpStream::connect("127.0.0.1:6379").is_ok()
}

async fn bus() -> Bus {
    let c = crabkit_redis::Client::connect(crabkit_redis::Options {
        address: "127.0.0.1:6379".into(),
        ..Default::default()
    })
    .await
    .unwrap();
    Bus::new(c, None, Default::default())
}

fn method(queue: bool, claim: bool, topic: &str) -> Method {
    Method { service: "CrabTest", method: "Echo", topic: vec![topic.to_owned()], queue, require_claim: claim }
}

/// The pub/sub connection is re-established (and re-subscribed) after the
/// server drops it.
#[tokio::test]
async fn survives_pubsub_reconnect() {
    tokio::task::LocalSet::new()
        .run_until(async {
            if !redis_up() {
                return;
            }
            let topic = crabkit_psrpc::new_id("r");
            let server = bus().await;
            server
                .register(
                    method(true, true, &topic),
                    None,
                    Rc::new(|inc| Box::pin(async move { Ok(inc.request.to_vec()) })),
                )
                .await
                .unwrap();
            let client = bus().await;
            let opts = RequestOpts::claimed(Duration::from_secs(2));
            assert_eq!(client.request("CrabTest", "Echo", &[&topic], b"a", &opts).await.unwrap().as_ref(), b"a");
            let admin = crabkit_redis::Client::connect(crabkit_redis::Options {
                address: "127.0.0.1:6379".into(),
                ..Default::default()
            })
            .await
            .unwrap();
            admin.cmd(&[b"CLIENT", b"KILL", b"TYPE", b"pubsub"]).await.unwrap();
            let mut ok = false;
            for _ in 0..20 {
                tokio::time::sleep(Duration::from_millis(250)).await;
                if client.request("CrabTest", "Echo", &[&topic], b"b", &opts).await.is_ok() {
                    ok = true;
                    break;
                }
            }
            assert!(ok, "no recovery after the pub/sub connections were killed");
        })
        .await;
}
