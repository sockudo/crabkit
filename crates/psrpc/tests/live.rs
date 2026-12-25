//! Loopback over a real Redis on 127.0.0.1:6379 (skipped when unavailable).

use std::rc::Rc;
use std::time::Duration;

use crabkit_psrpc::{Bus, Code, Error, Method, RequestOpts, Selection};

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

#[tokio::test]
async fn claimed_queue_rpc_roundtrip() {
    tokio::task::LocalSet::new()
        .run_until(async {
            if !redis_up() {
                return;
            }
            let topic = crabkit_psrpc::new_id("t");
            // two servers on the same queue: exactly one answers each request
            let servers = [bus().await, bus().await];
            let hits = Rc::new(std::cell::Cell::new(0));
            for s in &servers {
                let hits = hits.clone();
                let id = s.server_id().to_owned();
                s.register(
                    method(true, true, &topic),
                    None,
                    Rc::new(move |inc| {
                        hits.set(hits.get() + 1);
                        let id = id.clone();
                        Box::pin(async move {
                            if inc.request.as_ref() == b"fail" {
                                return Err(Error::new(Code::NotFound, "nope"));
                            }
                            let mut v = inc.request.to_vec();
                            v.extend_from_slice(id.as_bytes());
                            Ok(v)
                        })
                    }),
                )
                .await
                .unwrap();
            }
            let client = bus().await;
            let opts = RequestOpts::claimed(Duration::from_secs(3));
            for i in 0..5 {
                let body = format!("hello{i}");
                let r = client.request("CrabTest", "Echo", &[&topic], body.as_bytes(), &opts).await.unwrap();
                assert!(r.starts_with(body.as_bytes()));
            }
            assert_eq!(hits.get(), 5);
            let e = client.request("CrabTest", "Echo", &[&topic], b"fail", &opts).await.unwrap_err();
            assert_eq!(e.code, Code::NotFound);
            assert_eq!(e.msg, "nope");
            // nobody on this topic
            let mut o = opts.clone();
            o.selection = Selection { affinity_timeout: Duration::from_millis(300), ..Selection::FIRST };
            let e = client.request("CrabTest", "Echo", &["nobody"], b"x", &o).await.unwrap_err();
            assert_eq!(e.code, Code::Unavailable);
        })
        .await;
}

#[tokio::test]
async fn affinity_picks_highest_bid() {
    tokio::task::LocalSet::new()
        .run_until(async {
            if !redis_up() {
                return;
            }
            let topic = crabkit_psrpc::new_id("a");
            let mut ids = Vec::new();
            let mut keep = Vec::new();
            for aff in [0.2f32, 0.9, 0.5] {
                let s = bus().await;
                let id = s.server_id().to_owned();
                ids.push(id.clone());
                s.register(
                    method(false, true, &topic),
                    Some(Rc::new(move |_| aff)),
                    Rc::new(move |_| {
                        let id = id.clone();
                        Box::pin(async move { Ok(id.into_bytes()) })
                    }),
                )
                .await
                .unwrap();
                keep.push(s);
            }
            let client = bus().await;
            let mut opts = RequestOpts::claimed(Duration::from_secs(3));
            opts.selection = Selection::AFFINITY;
            let r = client.request("CrabTest", "Echo", &[&topic], b"", &opts).await.unwrap();
            assert_eq!(r.as_ref(), ids[1].as_bytes());
        })
        .await;
}

#[tokio::test]
async fn multi_collects_every_server() {
    tokio::task::LocalSet::new()
        .run_until(async {
            if !redis_up() {
                return;
            }
            let topic = crabkit_psrpc::new_id("m");
            let mut keep = Vec::new();
            for _ in 0..3 {
                let s = bus().await;
                s.register(method(false, false, &topic), None, Rc::new(|_| Box::pin(async { Ok(b"ok".to_vec()) })))
                    .await
                    .unwrap();
                keep.push(s);
            }
            let client = bus().await;
            let all =
                client.request_multi("CrabTest", "Echo", &[&topic], b"", Duration::from_millis(500)).await.unwrap();
            assert_eq!(all.len(), 3);
        })
        .await;
}

#[tokio::test]
async fn stream_roundtrip_and_close() {
    tokio::task::LocalSet::new()
        .run_until(async {
            if !redis_up() {
                return;
            }
            let topic = crabkit_psrpc::new_id("s");
            let server = bus().await;
            server
                .register_stream(
                    "CrabTest",
                    "Chat",
                    &[&topic],
                    false,
                    Rc::new(|stream, info| {
                        Box::pin(async move {
                            assert!(!info.node_id.is_empty());
                            // echo with a prefix until the client closes
                            while let Some(m) = stream.recv().await {
                                if m.as_ref() == b"bye" {
                                    return Err(Error::new(Code::NotFound, "done"));
                                }
                                let mut out = b"re:".to_vec();
                                out.extend_from_slice(&m);
                                stream.send(&out, None).await?;
                            }
                            Ok(())
                        })
                    }),
                )
                .await
                .unwrap();
            let client = bus().await;
            let mut opts = RequestOpts::claimed(Duration::from_secs(2));
            opts.require_claim = false;
            let s = client.open_stream("CrabTest", "Chat", &[&topic], &opts).await.unwrap();
            for i in 0..3 {
                let m = format!("m{i}");
                s.send(m.as_bytes(), None).await.unwrap();
                let r = s.recv().await.unwrap();
                assert_eq!(r.as_ref(), format!("re:m{i}").as_bytes());
            }
            // the server's handler ends with an error: the client sees it as the close cause
            s.send(b"bye", None).await.unwrap();
            assert!(s.recv().await.is_none());
            let e = s.err().unwrap();
            assert_eq!((e.code, e.msg.as_str()), (Code::NotFound, "done"));
            assert!(s.send(b"x", None).await.is_err());

            // a client close ends the server's recv loop
            let s = client.open_stream("CrabTest", "Chat", &[&topic], &opts).await.unwrap();
            s.send(b"a", None).await.unwrap();
            assert_eq!(s.recv().await.unwrap().as_ref(), b"re:a");
            s.close(None).await;
            assert_eq!(s.err().unwrap().code, Code::Canceled);

            // nobody serving: the open times out
            let mut o = opts.clone();
            o.timeout = Duration::from_millis(300);
            let e = client.open_stream("CrabTest", "Chat", &["nobody"], &o).await.err().unwrap();
            assert_eq!(e.code, Code::DeadlineExceeded);
        })
        .await;
}
