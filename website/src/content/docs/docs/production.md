---
title: Running in production
description: Scaling model, host tuning, health checks, graceful drain and failure behaviour.
---

## Scaling model

A room lives on exactly one node, which owns it in Redis. To serve more
concurrent calls, add nodes. A node's capacity is bounded by its CPU, memory and
bandwidth, the connection limits, and LiveKit's `limit.num_tracks` /
`limit.bytes_per_sec` if you set them. A node over those limits answers joins
with 503 and takes no new rooms, like livekit-server.

The fleet-wide limit is Redis. For large fleets, use the
[native keyspace](/docs/clustering/#redis-keyspaces) on a Redis Cluster, and
deploy in a few **cells** (one Redis Cluster plus its media nodes, for example per
region) to bound what one Redis failure can take down. Your backend picks the
cell when it hands out the join URL and token.

**Sizing:** measure one node with `bench/` on your hardware and your traffic mix
(audio-only calls are far cheaper than simulcast video). Keep it below about 70%
CPU at peak, and scale the node count from that. `crabkit.node_cpu_limit`
(default 0.9) keeps new rooms off nodes that are already busy.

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

- **File descriptors.** crabkit raises its soft `RLIMIT_NOFILE` to the hard limit
  at start and warns below 65536. Give it 1048576 (`LimitNOFILE`,
  `--ulimit nofile=`).
- **CPU.** One shard per core, pinned. Use whole cores, and in Kubernetes the
  `static` CPU manager policy. Set `crabkit.threads` to the cores you give the
  process.
- **Ports.** Each core has its own UDP port (`rtc.udp_port + core`) and ICE-TCP
  port (`rtc.tcp_port + core`). `crabkit ports` prints the ranges to open.
- **Network.** Media goes straight from clients to each node's IP (`NODE_IP` /
  `rtc.node_ip`). Only signaling (7880) goes through a load balancer, which must
  allow long-lived WebSockets.

## Health and lifecycle

| Endpoint | Meaning |
|---|---|
| `GET /` and `/healthz` | Liveness: the process serves HTTP. |
| `GET /readyz` | Readiness: 503 while draining, before the first cluster heartbeat, or while heartbeats to Redis fail. |
| `GET :6789/metrics` | Prometheus (`prometheus_port`). |

### Graceful drain

On the first SIGINT or SIGTERM the node:

1. turns `/readyz` to 503 and reports `SHUTTING_DOWN` in Redis, so no new rooms
   are placed on it;
2. keeps existing calls running until they end, or until
   `crabkit.max_drain_time`;
3. closes the remaining rooms with `SERVER_SHUTDOWN` (the SDKs reconnect and the
   room is recreated on another node), leaves the cluster registry and exits.

A second signal skips straight to step 3. Keep the orchestrator's grace period
(`terminationGracePeriodSeconds`, `TimeoutStopSec`) above `max_drain_time`.

### Port safety

Like livekit-server, crabkit refuses to start when its ports are taken
(`bind: address already in use`). Its cores share ports with `SO_REUSEPORT`, which
on its own would let a second process bind the same port and silently take part
of the traffic, so crabkit checks first.

## Failure behaviour

| Failure | What happens |
|---|---|
| A node dies | Its heartbeat stops. After `node_dead_after`, the next join for each of its rooms reassigns the room atomically, by compare-and-set in Redis, so two nodes cannot both take it. Clients reconnect through the SDKs' resume and reconnect. |
| Redis unreachable or slow | Commands time out after 2 s (connect 3 s), and connections use TCP keepalive. Rooms already on a node keep working, and accept new participants for `node_dead_after`. Joins for rooms that aren't local get a retryable 503 rather than a second copy of the room. `/readyz` turns 503. Reconnects use jittered backoff. |
| One node cut off from Redis (split brain) | Past `node_dead_after` the others may take its rooms over, so it refuses new participants for them (retryable 503) while its existing calls continue. When it reaches Redis again it checks each room; rooms another node owns now are evicted. Their participants get `STATE_MISMATCH` and `RECONNECT`, as livekit-server sends for a session it lost, and the SDKs rejoin on the owner. |
| Redis Cluster primary fails | Redis promotes its replica (typically 2–3 s). crabkit re-reads the topology after each failure and every second while sharded subscriptions are down, prefers a healthy primary over the failed one Redis still lists, and moves commands and subscriptions about a second after the promotion. Commands back off and retry meanwhile. |
| Redis down at startup | With Redis Cluster or Sentinel, the node exits instead of running alone next to the cluster. With a standalone address it starts, stays unready and refuses rooms until Redis answers. |
| Webhook endpoint slow or down | Each URL has its own ordered queue (1000 events) and a 10 s timeout per attempt, with 3 attempts. When a queue is full, events are dropped and counted, so memory stays bounded. |
| Connection floods | Per-shard and per-IP connection caps. Header, body and idle deadlines. ICE-TCP sockets need a frame within 5 s; TURN streams need their first message within 10 s. Malformed or ambiguous HTTP framing is rejected. |
| A core's thread fails | The process exits so the supervisor restarts it, instead of silently losing the rooms on that core. |

## Deployment files

The `deploy/` folder ships in every release archive:

| File | What it is |
|---|---|
| `seccomp-io-uring.json` | Legacy profile for io_uring images (0.1.0). Tokio builds use the runtime default. |
| `kubernetes/crabkit.yaml` | DaemonSet on the host network, probes, drain-aware rollout, PodDisruptionBudget |
| `crabkit.service` | systemd unit for VMs and bare metal |

See [Installation](/docs/installation/) for how to use them, and
[Observability](/docs/observability/) for what to alert on.
