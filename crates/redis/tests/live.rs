//! Live tests against real Redis deployments. Opt in with:
//!   REDIS_CLUSTER=127.0.0.1:7001   (3-master cluster)
//!   REDIS_SENTINEL=127.0.0.1:26379 (master name `mymaster`)
//! `redis-cli` must be on PATH (used to reshard / fail over).

use std::process::Command;
use std::time::{Duration, Instant};

use crabkit_redis::{Client, Options};

fn cli(args: &[&str]) -> String {
    let out = Command::new("redis-cli").args(args).output().expect("redis-cli");
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

#[tokio::test]
async fn cluster_routing_and_moved() {
    let Ok(seed) = std::env::var("REDIS_CLUSTER") else { return };
    let c = Client::connect(Options { cluster_addresses: vec![seed.clone()], ..Default::default() }).await.unwrap();

    // keys spread over every master
    for i in 0..200 {
        c.hset(&format!("ck:{i}"), "f", i.to_string().as_bytes()).await.unwrap();
    }
    for i in 0..200 {
        assert_eq!(c.hget(&format!("ck:{i}"), "f").await.unwrap(), Some(i.to_string().into_bytes()));
    }

    // move the slot of `ck:moved` to another master behind the client's back
    c.hset("ck:moved", "f", b"before").await.unwrap();
    let (host, port) = seed.split_once(':').unwrap();
    let slot = cli(&["-h", host, "-p", port, "cluster", "keyslot", "ck:moved"]);
    let nodes = cli(&["-h", host, "-p", port, "cluster", "nodes"]);
    let mut owner = None;
    let mut other = None;
    let slot_n: u16 = slot.parse().unwrap();
    for line in nodes.lines() {
        let f: Vec<&str> = line.split_whitespace().collect();
        let (id, addr) = (f[0], f[1].split('@').next().unwrap());
        let owns = f[8..].iter().any(|r| match r.split_once('-') {
            Some((a, b)) => (a.parse::<u16>().unwrap()..=b.parse::<u16>().unwrap()).contains(&slot_n),
            None => r.parse::<u16>().ok() == Some(slot_n),
        });
        if owns { owner = Some((id.to_owned(), addr.to_owned())) } else if other.is_none() { other = Some((id.to_owned(), addr.to_owned())) }
    }
    let ((src_id, src), (dst_id, dst)) = (owner.unwrap(), other.unwrap());
    let (sh, sp) = src.split_once(':').unwrap();
    let (dh, dp) = dst.split_once(':').unwrap();
    cli(&["-h", dh, "-p", dp, "cluster", "setslot", &slot, "importing", &src_id]);
    cli(&["-h", sh, "-p", sp, "cluster", "setslot", &slot, "migrating", &dst_id]);
    cli(&["-h", sh, "-p", sp, "migrate", dh, dp, "", "0", "5000", "keys", "ck:moved"]);
    for (h, p) in [(sh, sp), (dh, dp)] {
        cli(&["-h", h, "-p", p, "cluster", "setslot", &slot, "node", &dst_id]);
    }
    // the client still believes `src` owns the slot: it must follow MOVED
    assert_eq!(c.hget("ck:moved", "f").await.unwrap(), Some(b"before".to_vec()));
    c.hset("ck:moved", "f", b"after").await.unwrap();
    assert_eq!(cli(&["-h", dh, "-p", dp, "hget", "ck:moved", "f"]), "after");

    for i in 0..200 {
        c.cmd(&[b"DEL", format!("ck:{i}").as_bytes()]).await.unwrap();
    }
    c.cmd(&[b"DEL", b"ck:moved"]).await.unwrap();
}

#[tokio::test]
async fn sentinel_failover() {
    let Ok(sentinel) = std::env::var("REDIS_SENTINEL") else { return };
    let opts = Options {
        sentinel_master_name: "mymaster".into(),
        sentinel_addresses: vec![sentinel.clone()],
        ..Default::default()
    };
    let c = Client::connect(opts).await.unwrap();
    c.hset("ck:sentinel", "f", b"1").await.unwrap();
    let (h, p) = sentinel.split_once(':').unwrap();
    let before = cli(&["-h", h, "-p", p, "sentinel", "get-master-addr-by-name", "mymaster"]);
    cli(&["-h", h, "-p", p, "sentinel", "failover", "mymaster"]);

    // writes must succeed against the newly promoted primary
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut ok_after = false;
    while Instant::now() < deadline {
        let after = cli(&["-h", h, "-p", p, "sentinel", "get-master-addr-by-name", "mymaster"]);
        if after != before && c.hset("ck:sentinel", "f", b"2").await.is_ok() {
            ok_after = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(ok_after, "client did not follow the sentinel failover");
    assert_eq!(c.hget("ck:sentinel", "f").await.unwrap(), Some(b"2".to_vec()));
}
