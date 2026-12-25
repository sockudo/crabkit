---
title: Clustering
description: Multi-node crabkit over Redis, direct forwarding, mixed clusters with livekit-server, and Redis keyspaces.
---

Like livekit-server, crabkit scales out over Redis: nodes register themselves, a
room is owned by one node, and any node can serve requests for any room.

## How requests reach a room

A client's WebSocket or an API call can land on any node. If the room lives
elsewhere:

- **Between crabkit nodes (default `cluster_forwarding: direct`)**, the request
  goes straight to the owner's HTTP port. WebSocket signaling is spliced at layer
  4 and Twirp calls are forwarded, with no per-message work and nothing passing
  through Redis. If the owner can't be reached (the connect fails or takes over
  1 s; retried after 10 s), the node falls back to psrpc.
- **With `cluster_forwarding: psrpc`**, nodes reach each other only through Redis.
  Use this when nodes can't open TCP connections to each other.
- **To and from livekit-server nodes**, crabkit uses LiveKit's psrpc services
  (below).

Set `crabkit.advertise_address` if the address other nodes should use isn't the
bind or node IP.

## Mixed clusters with livekit-server

crabkit serves what livekit-server expects from a room's node:
`Signal.RelaySignal` (sequenced, retried batches), `RoomManager.CreateRoom`, the
per-room `Room` and `AgentDispatchInternal` topics, the per-participant
`Participant` and `WHIPParticipant` topics, and `WHIP.Create`. It calls the same
services for rooms on livekit-server nodes.

So WebSocket sessions, RoomService, AgentDispatch, egress `UpdateLayout`, SIP
transfer and WHIP all work through any node, whichever kind owns the room. This is
what makes a [gradual migration](/docs/migrating/#gradual-rollout-in-a-cluster)
possible.

## Redis

Crabkit uses redis-rs on the control runtime.

- **Standalone**, **Cluster** (hash slots, `MOVED`/`ASK`) and **Sentinel**
  (primary watch with failover).
- **RESP3** for standalone commands with RESP2 fallback. Classic standalone
  subscriptions use RESP2. Cluster subscriptions use RESP3.

Choose one endpoint configuration. For example, use a standalone server.

```yaml
redis:
  address: redis:6379
```

For Redis Cluster, replace `address` with `cluster_addresses`.

```yaml
redis:
  cluster_addresses: [redis-0:6379, redis-1:6379, redis-2:6379]
```

For Sentinel, supply the primary name and discovery addresses.

```yaml
redis:
  sentinel_master_name: mymaster
  sentinel_addresses: [sentinel-0:26379, sentinel-1:26379]
```

### Redis and Valkey TLS

Use a build from `main` for mutual TLS (mTLS). Version 0.1.0 predates this
feature. Set `redis.tls.enabled` explicitly. Certificate paths alone do
not enable TLS.

Plaintext remains the default. To require a verified connection and present
a client certificate, set the following fields in the server configuration.

```yaml
redis:
  address: "10.0.0.8:6379"
  tls:
    enabled: true
    server_name: cache.example.org
    ca_cert_file: /etc/crabkit/ca.pem
    client_cert_file: /etc/crabkit/client.pem
    client_key_file: /etc/crabkit/client.key
```

Use PEM files readable by the service account. Mount the private key as a
secret. Omit both client files for server-only TLS and omit the CA file
to use system roots. The legacy `redis.use_tls: true` also enables verified
TLS with system roots. The server and `list-nodes` use the same settings.

A standalone endpoint can use `server_name` to verify a DNS name while
dialing an IP address. Otherwise the address determines the expected
certificate name. For Cluster and Sentinel, omit `server_name` and include
every advertised hostname or IP in the corresponding certificate. Crabkit
rejects a name override in those modes and rejects `insecure: true` when TLS
is enabled. A failed TLS handshake never falls back to plaintext.

### psrpc

crabkit implements LiveKit's RPC framework over Redis pub/sub, wire-compatible
with `livekit/psrpc` v0.8.x: requests, claims and affinity bidding, queue RPCs
(deduplicated with psrpc's `SET NX` lock), multi RPCs, streams, gzipped payloads
and LiveKit's retry policies.

## Redis keyspaces

`crabkit.cluster_keyspace` picks the Redis layout:

| | `livekit` (default) | `native` |
|---|---|---|
| Mix with livekit-server nodes | yes | no: crabkit nodes only |
| Room ownership | one `room_node_map` hash for the whole fleet | one key per room, spread over every Redis Cluster shard |
| Node registry | one `nodes` hash; placement reads all of it | a lease per node (expires on its own); placement samples 8 nodes |
| Rooms of a crashed node | stay listed until taken over | released when the node is pruned |
| psrpc subscriptions | ~10 per participant + ~8 per room, changed on every join and leave | a fixed set per node (≈45), whatever the load |
| Pub/sub on Redis Cluster | classic `PUBLISH`: every message is copied to every Redis node | crabkit-to-crabkit services use sharded `SPUBLISH`: one shard per channel |
| LiveKit egress, ingress, SIP, Agents | work | work (their `IOInfo` services stay on classic pub/sub) |
| Client SDKs | unchanged | unchanged |

Measured on a 3-primary Redis Cluster with one node and 20 participants in 3
rooms: the `livekit` layout held 491 pub/sub channels, growing with every
participant; `native` held 34 classic and 45 sharded channels, the same as when
idle.

All nodes of a cluster must use the same layout. Switch by starting a new
cluster or restarting every node at once, not node by node.

## Node registry and stats

With the `livekit` keyspace, crabkit uses LiveKit's keys (`nodes`,
`room_node_map`, `rooms`, `room_participants:<room>`), including node stats: CPU
load, load averages, memory and LiveKit's rate windows. `crabkit list-nodes`
prints the same table as `livekit-server list-nodes`, including on mixed clusters.

Rooms on dead nodes are reassigned, and `CreateRoom` honours `node_id`.
