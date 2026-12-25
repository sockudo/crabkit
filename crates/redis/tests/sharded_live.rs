//! Live tests of sharded pub/sub against real Redis servers that the tests
//! start themselves. Opt in with:
//!   CRABKIT_REDIS_BIN=/dir/with/redis-server-and-redis-cli
//!   CRABKIT_REDIS_TMP=/scratch/dir   (optional; default: system temp dir)
//! Uses ports 7101-7103 (3-primary cluster) and 7110 (standalone).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use crabkit_redis::{Client, Message, Options, PubSub, Value, hash_slot};

type Rx = crossfire::AsyncRx<crossfire::mpsc::List<Message>>;

const CLUSTER_PORTS: [u16; 3] = [7101, 7102, 7103];
const STANDALONE_PORT: u16 = 7110;

/// Redis servers started by a test; killed (and their files removed) on drop.
struct Servers {
    bin: PathBuf,
    dir: PathBuf,
    children: Vec<(u16, Child)>,
}

impl Servers {
    fn new(bin: PathBuf, name: &str) -> Self {
        let root = std::env::var_os("CRABKIT_REDIS_TMP").map_or_else(std::env::temp_dir, PathBuf::from);
        let dir = root.join(format!("crabkit-redis-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self { bin, dir, children: Vec::new() }
    }

    fn start(&mut self, port: u16, cluster: bool) {
        assert!(std::net::TcpStream::connect(("127.0.0.1", port)).is_err(), "port {port} already in use");
        let dir = self.dir.join(port.to_string());
        std::fs::create_dir_all(&dir).unwrap();
        // newer builds refuse a plaintext cluster bus unless told it is
        // trusted; older ones do not know the option: try both
        let variants: &[&[&str]] = if cluster { &[&["--cluster-bus-port-protected-mode", "no"], &[]] } else { &[&[]] };
        for extra in variants {
            let mut cmd = Command::new(self.bin.join("redis-server"));
            cmd.args(["--port", &port.to_string(), "--bind", "127.0.0.1", "--save", "", "--appendonly", "no"])
                .arg("--dir")
                .arg(&dir)
                .arg("--logfile")
                .arg(dir.join("redis.log"))
                .args(*extra);
            if cluster {
                cmd.args(["--cluster-enabled", "yes", "--cluster-config-file", "nodes.conf", "--cluster-node-timeout", "3000"]);
            }
            let mut child = cmd.stdout(Stdio::null()).stderr(Stdio::null()).spawn().expect("redis-server");
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                if self.cli(port, &["ping"]) == "PONG" {
                    self.children.push((port, child));
                    return;
                }
                if child.try_wait().unwrap().is_some() {
                    break; // rejected its configuration
                }
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
        panic!("redis-server on {port} did not start");
    }

    fn cli(&self, port: u16, args: &[&str]) -> String {
        let out = Command::new(self.bin.join("redis-cli"))
            .args(["-h", "127.0.0.1", "-p", &port.to_string()])
            .args(args)
            .stderr(Stdio::null())
            .output()
            .expect("redis-cli");
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    fn create_cluster(&mut self) {
        for p in CLUSTER_PORTS {
            self.start(p, true);
        }
        let nodes: Vec<String> = CLUSTER_PORTS.iter().map(|p| format!("127.0.0.1:{p}")).collect();
        let out = Command::new(self.bin.join("redis-cli"))
            .args(["--cluster", "create"])
            .args(&nodes)
            .args(["--cluster-replicas", "0", "--cluster-yes"])
            .output()
            .expect("redis-cli --cluster create");
        assert!(out.status.success(), "cluster create: {}", String::from_utf8_lossy(&out.stdout));
        let deadline = Instant::now() + Duration::from_secs(20);
        while !CLUSTER_PORTS.iter().all(|p| self.cli(*p, &["cluster", "info"]).contains("cluster_state:ok")) {
            assert!(Instant::now() < deadline, "cluster did not converge");
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Connections on `port` with at least one shard-channel subscription,
    /// and their total `ssub` count.
    fn ssub_conns(&self, port: u16) -> (usize, usize) {
        let list = self.cli(port, &["client", "list"]);
        let counts: Vec<usize> = list
            .lines()
            .filter_map(|l| l.split_whitespace().find_map(|f| f.strip_prefix("ssub=")).and_then(|n| n.parse().ok()))
            .filter(|n| *n > 0)
            .collect();
        (counts.len(), counts.iter().sum())
    }

    fn myid(&self, port: u16) -> String {
        self.cli(port, &["cluster", "myid"])
    }
}

impl Drop for Servers {
    fn drop(&mut self) {
        for (_, c) in &mut self.children {
            let _ = c.kill();
            let _ = c.wait();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn bin() -> Option<PathBuf> {
    std::env::var_os("CRABKIT_REDIS_BIN").map(PathBuf::from).filter(|p| Path::new(p).join("redis-server").exists())
}

/// Every message arriving within `d`.
async fn collect(rx: &Rx, d: Duration) -> Vec<Message> {
    let deadline = Instant::now() + d;
    let mut got = Vec::new();
    while let Ok(Ok(m)) = tokio::time::timeout_at(deadline.into(), rx.recv()).await {
        got.push(m);
    }
    got
}

/// Publish one message per channel and check each arrives exactly once.
async fn roundtrip(publisher: &Client, rx: &Rx, chans: &[String], tag: &str) {
    for ch in chans {
        publisher.spublish(ch, format!("{tag}:{ch}").as_bytes()).await.unwrap();
    }
    let got = collect(rx, Duration::from_millis(800)).await;
    let mut seen: HashMap<String, usize> = HashMap::new();
    for m in got {
        let payload = String::from_utf8(m.payload).unwrap();
        let ch = String::from_utf8(m.channel).unwrap();
        assert_eq!(payload, format!("{tag}:{ch}"), "stale or foreign message");
        *seen.entry(ch).or_default() += 1;
    }
    for ch in chans {
        assert_eq!(seen.get(ch), Some(&1), "{tag}: channel {ch} got {:?} messages (all: {seen:?})", seen.get(ch));
    }
}

/// Keep publishing to `ch` until a message arrives (the subscription moved
/// or was re-established), or panic after `d`.
async fn await_delivery(publisher: &Client, rx: &Rx, ch: &str, d: Duration) -> Duration {
    let start = Instant::now();
    let mut i = 0;
    loop {
        assert!(start.elapsed() < d, "{ch}: no delivery within {d:?}");
        i += 1;
        let _ = publisher.spublish(ch, format!("probe{i}").as_bytes()).await;
        if collect(rx, Duration::from_millis(100)).await.iter().any(|m| m.channel == ch.as_bytes()) {
            // drain probes still in flight
            collect(rx, Duration::from_millis(300)).await;
            return start.elapsed();
        }
    }
}

/// Port of the primary owning `slot` according to `CLUSTER SLOTS`.
async fn owner_port(c: &Client, slot: u16) -> u16 {
    let Value::Array(ranges) = c.cmd(&[b"CLUSTER", b"SLOTS"]).await.unwrap() else { panic!("CLUSTER SLOTS") };
    for r in ranges {
        let Value::Array(r) = r else { continue };
        let (a, b) = (r[0].as_int().unwrap() as u16, r[1].as_int().unwrap() as u16);
        let Value::Array(m) = &r[2] else { continue };
        if (a..=b).contains(&slot) {
            return m[1].as_int().unwrap() as u16;
        }
    }
    panic!("no owner for slot {slot}");
}

async fn subscribe_all(ps: &PubSub, chans: &[String]) {
    for ch in chans {
        ps.subscribe(ch, Duration::from_secs(5)).await.unwrap();
    }
}

#[tokio::test]
async fn sharded_pubsub_cluster() {
    let Some(bin) = bin() else { return };
    let mut srv = Servers::new(bin, "cluster");
    srv.create_cluster();
    let opts = Options { cluster_addresses: vec!["127.0.0.1:7101".into()], ..Default::default() };
    let sub = Client::connect(opts.clone()).await.unwrap();
    let publisher = Client::connect(opts).await.unwrap();
    let dropped_before = crabkit_redis::PUBSUB_DROPPED.load(Ordering::Relaxed);

    // three channels per primary, plus two sharing a hash tag
    let mut by_port: HashMap<u16, Vec<String>> = HashMap::new();
    for i in 0.. {
        let ch = format!("crabkit:shard:{i}");
        let port = owner_port(&publisher, hash_slot(ch.as_bytes())).await;
        let v = by_port.entry(port).or_default();
        if v.len() < 3 {
            v.push(ch);
        }
        if by_port.len() == 3 && by_port.values().all(|v| v.len() == 3) {
            break;
        }
    }
    let mut chans: Vec<String> = by_port.values().flatten().cloned().collect();
    chans.extend(["{room42}.a".to_owned(), "{room42}.b".to_owned()]);
    let (ps, rx) = sub.sharded_pubsub();
    subscribe_all(&ps, &chans).await;

    // (1) one connection per primary, every channel subscribed exactly once
    for p in CLUSTER_PORTS {
        assert_eq!(srv.ssub_conns(p).0, 1, "port {p}: expected exactly one sharded subscriber connection");
    }
    let total: usize = CLUSTER_PORTS.iter().map(|p| srv.ssub_conns(*p).1).sum();
    assert_eq!(total, chans.len());
    roundtrip(&publisher, &rx, &chans, "initial").await;
    // classic PUBLISH does not reach sharded subscribers
    publisher.publish(&chans[0], b"classic").await.unwrap();
    assert!(collect(&rx, Duration::from_millis(300)).await.is_empty());

    // (2) live slot migration of a subscribed channel's slot
    let (&src, src_chans) = by_port.iter().next().unwrap();
    let mig = src_chans[0].clone();
    let stay = src_chans[1].clone(); // stays on `src`: must keep working
    let dst = *CLUSTER_PORTS.iter().find(|p| **p != src).unwrap();
    let slot = hash_slot(mig.as_bytes()).to_string();
    let (src_id, dst_id) = (srv.myid(src), srv.myid(dst));
    let before_src = srv.ssub_conns(src).1;
    let before_dst = srv.ssub_conns(dst).1;
    assert_eq!(srv.cli(dst, &["cluster", "setslot", &slot, "importing", &src_id]), "OK");
    assert_eq!(srv.cli(src, &["cluster", "setslot", &slot, "migrating", &dst_id]), "OK");
    // no keys live in the slot; channels need no MIGRATE
    assert_eq!(srv.cli(src, &["cluster", "countkeysinslot", &slot]), "0");
    // during the migration the source keeps serving the channel
    roundtrip(&publisher, &rx, std::slice::from_ref(&mig), "migrating").await;
    for p in [dst, src] {
        assert_eq!(srv.cli(p, &["cluster", "setslot", &slot, "node", &dst_id]), "OK");
    }
    for p in CLUSTER_PORTS.into_iter().filter(|p| *p != src && *p != dst) {
        srv.cli(p, &["cluster", "setslot", &slot, "node", &dst_id]);
    }
    let took = await_delivery(&publisher, &rx, &mig, Duration::from_secs(10)).await;
    eprintln!("subscription followed the migrated slot in {took:?}");
    assert_eq!(srv.ssub_conns(src).1, before_src - 1, "source still holds the migrated channel");
    assert_eq!(srv.ssub_conns(dst).1, before_dst + 1);
    assert_eq!(srv.ssub_conns(dst).0, 1, "a second connection to the destination was opened");
    roundtrip(&publisher, &rx, &chans, "after-migration").await;
    roundtrip(&publisher, &rx, std::slice::from_ref(&stay), "stayed").await;

    // (3) the server kills the subscriber connection on one primary
    let victim = *CLUSTER_PORTS.iter().find(|p| **p != dst).unwrap();
    let victim_ch = by_port[&victim].iter().find(|c| **c != mig).cloned().unwrap();
    let held = srv.ssub_conns(victim);
    let killed = srv.cli(victim, &["client", "kill", "type", "pubsub"]);
    assert_ne!(killed, "0", "CLIENT KILL TYPE pubsub killed nothing");
    let took = await_delivery(&publisher, &rx, &victim_ch, Duration::from_secs(10)).await;
    eprintln!("resubscribed after CLIENT KILL in {took:?}");
    assert_eq!(srv.ssub_conns(victim), held);
    roundtrip(&publisher, &rx, &chans, "after-kill").await;

    // unsubscribe: the channel stops; a primary with no channels left loses
    // its connection
    let mut gone = Vec::new();
    for ch in &chans {
        if owner_port(&publisher, hash_slot(ch.as_bytes())).await == victim {
            gone.push(ch.clone());
        }
    }
    for ch in &gone {
        ps.unsubscribe(ch);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let rest: Vec<String> = chans.iter().filter(|c| !gone.contains(c)).cloned().collect();
    roundtrip(&publisher, &rx, &rest, "after-unsubscribe").await;
    for ch in &gone {
        publisher.spublish(ch, b"nobody").await.unwrap();
    }
    assert!(collect(&rx, Duration::from_millis(300)).await.is_empty());
    assert_eq!(srv.ssub_conns(victim), (0, 0), "idle primary connection was kept");
    // and subscribing again reopens it
    ps.subscribe(&gone[0], Duration::from_secs(5)).await.unwrap();
    roundtrip(&publisher, &rx, &gone[..1], "resubscribed").await;
    assert_eq!(srv.ssub_conns(victim), (1, 1));

    assert_eq!(crabkit_redis::PUBSUB_DROPPED.load(Ordering::Relaxed), dropped_before);
    drop((ps, rx, sub, publisher));
}

#[tokio::test]
async fn sharded_pubsub_standalone_falls_back_to_classic() {
    let Some(bin) = bin() else { return };
    let mut srv = Servers::new(bin, "standalone");
    srv.start(STANDALONE_PORT, false);
    let c = Client::connect(Options { address: format!("127.0.0.1:{STANDALONE_PORT}"), ..Default::default() }).await.unwrap();
    let (ps, rx) = c.sharded_pubsub();
    let chans = vec!["a".to_owned(), "{tag}.b".to_owned()];
    subscribe_all(&ps, &chans).await;
    // classic SUBSCRIBE underneath
    assert_eq!(srv.cli(STANDALONE_PORT, &["pubsub", "numsub", "a"]), "a\n1");
    roundtrip(&c, &rx, &chans, "standalone").await;
    // reconnect after the server kills the connection
    srv.cli(STANDALONE_PORT, &["client", "kill", "type", "pubsub"]);
    await_delivery(&c, &rx, "a", Duration::from_secs(10)).await;
    roundtrip(&c, &rx, &chans, "standalone-after-kill").await;
    drop((ps, rx, c));
}
