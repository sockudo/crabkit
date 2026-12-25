---
title: Migrating from livekit-server
description: What stays the same when you switch to crabkit, and what to change.
---

Most deployments need no changes beyond swapping the binary and opening a wider
port range.

## What stays the same

- **Config file.** crabkit reads livekit-server's `livekit.yaml`. TOML works too
  (`livekit.toml`, or a TOML `LIVEKIT_CONFIG` body).
- **Command line.** The base flags are livekit-server's: `--config`,
  `--config-body`, `--key-file`, `--keys`, `--region`, `--node-ip`, `--udp-port`,
  `--redis-host`, `--redis-password`, `--turn-cert`, `--turn-key`, `--bind` and
  `--dev`, each with its `LIVEKIT_*` environment variable.
- **Every scalar config key is also a flag and a variable**, for example
  `--rtc.tcp_port 7881` or `LIVEKIT_ROOM_EMPTY_TIMEOUT=60`. Run
  `crabkit help-verbose` to list them.
- **Subcommands:** `generate-keys`, `ports`, `list-nodes`, `help-verbose`,
  `create-join-token`.
- **Clients and backends.** Tokens, signaling, the Twirp API (protobuf and JSON)
  and webhooks are the same, so SDKs and server code need no changes.
- **Redis layout.** By default crabkit uses LiveKit's keys, so crabkit and
  livekit-server nodes can share one Redis.
- **ICE.** As in LiveKit, the server runs full ICE unless `rtc.use_ice_lite: true`
  is set.

## What changes: ports

Each core gets its own media ports, starting at `rtc.udp_port` (UDP, default
7882) and `rtc.tcp_port` (ICE-TCP, default 7881). Open a range as wide as your
core count. `crabkit ports` prints the exact ranges for a config:

```text
$ crabkit --dev ports
TCP Ports
7880 - HTTP service
7881-7912 - ICE/TCP
UDP Ports
7882-7913 - ICE/UDP
```

This is what lets crabkit steer each participant's media straight to the core
that owns it. See [Architecture](/docs/architecture/).

## Check Redis before switching nodes

On the development branch, a node exits if it cannot connect to a configured
Redis endpoint during startup. Run `crabkit --config livekit.yaml list-nodes`
as the service user with the same network access and certificate mounts.

If you use TLS, check the [certificate settings](/docs/clustering/#redis-and-valkey-tls).
Crabkit rejects `redis.tls.insecure: true` when `redis.tls.enabled` is set.
With Sentinel or Cluster, each server must present a certificate valid for
its advertised address.

## Gradual rollout in a cluster

If your livekit-server nodes share a Redis, you can add crabkit nodes to the same
cluster and replace nodes one at a time:

1. Start a crabkit node with the same config file (same `redis:` and `keys:`).
   Keep the default `crabkit.cluster_keyspace: livekit`.
2. It registers in LiveKit's `nodes` hash and takes new rooms. Rooms on either
   kind of node are reachable through either node's API and WebSocket endpoint.
3. Drain a livekit-server node (SIGTERM, then wait), and replace it with crabkit.
   Repeat.

Once every node is crabkit, you can switch to the
[native keyspace](/docs/clustering/#redis-keyspaces) for larger fleets. Do that
by starting a new cluster or restarting every node at once, not node by node.

## Optional crabkit settings

Everything under `crabkit:` is optional. See
[Configuration](/docs/configuration/) for the full list.

```yaml
crabkit:
  threads: 0                 # shards; 0 = one per core
  fanout_threshold: 16       # local subscribers per room before spreading across cores
  cluster_forwarding: direct # or psrpc: reach other nodes only through Redis
```

## Known differences

A short list of behaviours that differ on purpose, such as TURN not being an open
relay, is on [Known differences](/docs/differences/).
