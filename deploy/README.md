# Running crabkit in production

This directory holds what you need to run crabkit as a fleet:

| File | What it is |
|---|---|
| [Releases](https://github.com/sockudo/crabkit/releases) | Linux executables: `x86_64` and `aarch64`, glibc (2.28+) and static musl, with checksums and separate debug info |
| [`../Dockerfile`](../Dockerfile) | Build from source (distroless, non-root) |
| [`kubernetes/crabkit.yaml`](kubernetes/crabkit.yaml) | DaemonSet on the host network, probes, drain-aware rollout, PodDisruptionBudget |
| [`crabkit.service`](crabkit.service) | systemd unit for VMs and bare metal |

For Kubernetes, build the top-level Dockerfile, push the image to your
registry and replace `registry.example.com/crabkit:tokio` in the DaemonSet.
Keep the pod's `RuntimeDefault` seccomp profile. For an older release, use
the deployment files packaged with that release.

## Scaling model

One crabkit node serves rooms; a room lives on exactly one node, which owns
it in Redis. To serve more concurrent calls you add nodes. A node's capacity
is bounded by its CPU, memory and bandwidth, the connection limits below, and
LiveKit's `limit.num_tracks` / `limit.bytes_per_sec` if you set them (a node
over them answers joins with 503 and takes no new rooms, like livekit-server).

The fleet-wide limit is Redis. `crabkit.cluster_keyspace` picks the layout:

| | `livekit` (default) | `native` |
|---|---|---|
| Mix with livekit-server nodes | yes | no: crabkit nodes only |
| Room ownership | one `room_node_map` hash for the whole fleet | one key per room, spread over every Redis Cluster shard |
| Node registry | one `nodes` hash; placement reads all of it | a lease per node (expires on its own); placement samples 8 nodes |
| Rooms of a crashed node | stay listed until taken over | released when the node is pruned |
| psrpc subscriptions | ~10 per participant + ~8 per room, (un)subscribed on every join/leave | a fixed set per node (≈45), whatever the load |
| pub/sub on Redis Cluster | classic `PUBLISH`: every message is copied to every Redis node | crabkit-to-crabkit services use sharded `SPUBLISH`: one shard per channel |
| LiveKit egress / ingress / SIP / Agents | work | work (their `IOInfo` services stay on classic pub/sub, which they speak) |
| Client SDKs | unchanged | unchanged |

Measured on a 3-primary Redis Cluster with one node and 20 participants in
3 rooms: the `livekit` layout held 491 pub/sub channels (growing with every
participant), `native` held 34 classic + 45 sharded channels, the same as
when idle.

With `native` and Redis Cluster, Redis capacity grows with its shard count,
so one cluster can serve a much larger fleet. All nodes of a cluster must use
the same layout; switch by starting a new cluster (or restarting every node
at once), not node by node.

It is still worth deploying in a few **cells** (one Redis Cluster plus its
media nodes, e.g. per region) to bound what one Redis failure can take down.
Your backend picks the cell when it hands out the join URL and token.

Rough sizing: measure one node with `bench/` on your hardware and your
traffic mix (audio-only calls are far cheaper than simulcast video), keep it
below about 70% CPU at peak, and scale the node count from that.
`crabkit.node_cpu_limit` (default 0.9) keeps new rooms off nodes that are
already busy.

## Host setup

```sh
# UDP buffers: crabkit asks for 8 MiB per media socket; the kernel caps
# the request at these values (defaults are ~200 KiB)
sysctl -w net.core.rmem_max=16777216 net.core.wmem_max=16777216
sysctl -w net.core.netdev_max_backlog=65536
# many TCP clients (signaling, ICE-TCP, TURN)
sysctl -w net.core.somaxconn=65535 net.ipv4.tcp_max_syn_backlog=65535
sysctl -w fs.file-max=4194304
```

- **File descriptors:** crabkit raises its soft `RLIMIT_NOFILE` to the hard
  limit at start and warns below 65536. Give it 1048576 (`LimitNOFILE`,
  `--ulimit nofile=`).
- **CPU:** one shard per core, pinned. Use whole cores, and in Kubernetes the
  `static` CPU manager policy. Set `crabkit.threads` to the cores you give
  the process.
- **Ports:** each core has its own UDP port (`rtc.udp_port + core`) and ICE-TCP
  port (`rtc.tcp_port + core`). `crabkit ports` prints the ranges to open.
- **Network:** media goes straight from clients to each node's IP (`NODE_IP`
  / `rtc.node_ip`). Only signaling (7880) goes through a load balancer, which
  must allow long-lived WebSockets.

## Configuration for production

YAML (livekit-server's format) and TOML are both accepted: a `.toml` file is
read as TOML, and `--config-body` / `LIVEKIT_CONFIG` are detected from their
content. Every key, and every `--flag` / `LIVEKIT_*` override, works the same
in both.

```yaml
port: 7880
prometheus_port: 6789
rtc:
  udp_port: 7882
  tcp_port: 7881
  use_external_ip: false     # set node_ip explicitly, or true behind 1:1 NAT
redis:
  address: redis:6379          # or cluster_addresses / sentinel_*
keys:
  APIxxxxxxxx: <secret of 32+ characters>
logging:
  json: true                   # one JSON object per line
crabkit:
  threads: 0                   # 0 = every core
  max_drain_time: 30m          # SIGTERM: drain at most this long, then close rooms
  node_dead_after: 10s         # heartbeat age after which a node's rooms move
  node_cpu_limit: 0.9          # no new rooms above this CPU load
  max_connections_per_shard: 0 # 0 = 90% of the fd limit, split across cores
  max_connections_per_ip: 0    # 0 = unlimited; mind carrier-grade NAT
  http_idle_timeout: 120s      # keep-alive connections
  http_request_timeout: 30s    # a request's head and body (slowloris guard)
  cluster_keyspace: native     # crabkit-only cluster (see Scaling model); default livekit
limit:
  num_tracks: 0                # LiveKit: tracks in+out per node before joins get 503 (0 = off)
  bytes_per_sec: 0             # LiveKit: media bytes/s per node before joins get 503 (0 = off)
```

The same in TOML:

```toml
port = 7880
prometheus_port = 6789

[redis]
cluster_addresses = ["redis-0:6379", "redis-1:6379", "redis-2:6379"]

[keys]
APIxxxxxxxx = "<secret of 32+ characters>"

[logging]
json = true

[crabkit]
max_drain_time = "30m"
cluster_keyspace = "native"
```

Never run `--dev` or `development: true` in production: both install the
public `devkey` / `secret` pair.

## Check Redis connectivity

For [Redis or Valkey mutual TLS](../README.md#redis-and-valkey-tls), mount
the PEM files read-only and make them readable by the service user.
Run `crabkit --config /etc/crabkit/livekit.yaml list-nodes` with the same
mounts and credentials before draining a node. This checks registry reads.
After startup, check `/readyz` for a successful heartbeat.

## Health and lifecycle

| Endpoint | Meaning |
|---|---|
| `GET /` and `/healthz` | Liveness: the process serves HTTP. |
| `GET /readyz` | Readiness: 503 while draining, before the first cluster heartbeat, or while heartbeats to Redis fail. |
| `GET :6789/metrics` | Prometheus. |

On the first SIGTERM the node:

1. turns `/readyz` to 503 and reports `SHUTTING_DOWN` in Redis, so no new rooms
   are placed on it;
2. keeps existing calls running until they end, or until
   `crabkit.max_drain_time`;
3. closes the remaining rooms (`SERVER_SHUTDOWN`; the SDKs reconnect and the
   room is recreated on another node), leaves the cluster registry and exits.

A second signal skips straight to step 3. Keep the orchestrator's grace period
(`terminationGracePeriodSeconds`, `TimeoutStopSec`) above `max_drain_time`.

## Failure behaviour

| Failure | What happens |
|---|---|
| A node dies | Its heartbeat stops. After `node_dead_after`, the next join for each of its rooms reassigns the room atomically, by compare-and-set in Redis, so two nodes cannot both take it. Clients reconnect via the SDKs' resume/reconnect. |
| Redis unreachable or slow | After startup, Redis commands have a five-second overall deadline. Failed heartbeats make `/readyz` return 503. Existing calls continue. For up to `node_dead_after`, the node can still admit participants to local rooms. Other joins receive a retryable 503. |
| One node cut off from Redis (split brain) | Past `node_dead_after` the others may take its rooms over, so it refuses new participants for them (retryable 503) while its existing calls continue. When it reaches Redis again it checks each room: rooms another node owns now are evicted. Their participants get `STATE_MISMATCH` + `RECONNECT`, as livekit-server sends for a session it lost, and the SDKs rejoin on the owner. One room has one copy again (`crabkit_cluster_rooms_evicted_total`). |
| Redis Cluster primary fails | After Redis promotes a replica, redis-rs updates command routing. Crabkit reconnects and restores subscriptions. Recovery time depends on cluster election and connectivity. |
| Redis down at startup | On `main`, the node exits if it cannot connect to a configured Redis endpoint. This includes standalone Redis, Sentinel and Cluster. Check the endpoint, credentials and certificate paths before restarting. |
| Webhook endpoint slow or down | Each URL has its own ordered delivery queue (1000 events) and a 10 s timeout per attempt, with 3 attempts. When a queue is full, events are dropped and counted, so memory stays bounded. |
| Connection floods | Per-shard and per-IP connection caps. Header, body and idle deadlines. ICE-TCP sockets need a frame within 5 s; TURN streams need their first message within 10 s. Malformed or ambiguous HTTP framing is rejected. |
| A core's thread fails | The process exits (the supervisor restarts it), instead of losing the rooms on that core silently. |

## Metrics to alert on

| Metric | Alert when |
|---|---|
| `crabkit_cluster_heartbeat_age_seconds` | above `node_dead_after / 2` |
| `crabkit_redis_connection_errors_total` | rate above 0 for minutes |
| `crabkit_tcp_connections` / `crabkit_tcp_connections_limit` | above 80% |
| `crabkit_tcp_connections_refused_total` | rising (limits too low, or an attack) |
| `crabkit_webhook_dropped_total`, `crabkit_webhook_failed_total` | rising |
| `crabkit_udp_dropped_total{kind="send"}` | rising (NIC or socket buffers full) |
| `process_open_fds` / `process_max_fds` | above 80% |
| `livekit_participant_total`, `livekit_room_total` | capacity planning |
