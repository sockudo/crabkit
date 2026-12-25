---
title: Release notes
description: What's in each crabkit release.
---

## Unreleased

These changes are available in [source builds](/docs/installation/#from-source).
The v0.1.0 download and container image still use Compio.

- Each media shard runs on a dedicated Tokio thread. A separate worker pool
  handles Axum HTTP requests, Redis and webhooks. See [Architecture](/docs/architecture/).
- Tokio containers use the default seccomp profile. The [Kubernetes
  manifest](/docs/installation/#kubernetes) uses `RuntimeDefault`.
- The server and `list-nodes` support [Redis and Valkey mutual TLS](/docs/clustering/#redis-and-valkey-tls).
  A node exits if it cannot establish a configured Redis connection at startup.

See the [paired runtime benchmarks](/docs/benchmarks/#tokio-and-compio) for
media latency, join time and resource use.

## 0.1.0

The first public release of crabkit: a LiveKit-compatible WebRTC SFU, rewritten
in Rust.

Download it from the [GitHub release](https://github.com/sockudo/crabkit/releases/tag/v0.1.0); the full list of changes is in the
[changelog](https://github.com/sockudo/crabkit/blob/main/CHANGELOG.md).

For the 0.1.0 container, use the [seccomp profile shipped with v0.1.0](https://github.com/sockudo/crabkit/blob/v0.1.0/deploy/seccomp-io-uring.json).
The following command is specific to that image.

```sh
curl -fsSLO https://raw.githubusercontent.com/sockudo/crabkit/v0.1.0/deploy/seccomp-io-uring.json
docker run --rm --network host --security-opt seccomp=seccomp-io-uring.json sockudo/crabkit:0.1.0 --dev
```

### Highlights

- **Drop-in for livekit-server.** Same config file, CLI flags, environment
  variables, tokens, signaling (`/rtc` and `/rtc/v1`), Twirp API and webhooks.
  The official SDKs, Agents, egress, ingress and SIP workers work unchanged.
- **Thread-per-core engine.** One pinned io_uring runtime per core, sans-IO WebRTC
  (str0m), multi-core fan-out with `Arc`-shared packets and batched `sendmmsg`.
- **Benchmarks.** At 250 subscribers in one room: 2.8× lower median latency, 13%
  less CPU time and half the memory of livekit-server on the same 4 cores
  ([details](/docs/benchmarks/)).
- **Clustering.** Redis standalone, Cluster and Sentinel; direct node-to-node
  forwarding with psrpc fallback; mixed clusters with livekit-server; an optional
  native keyspace with sharded pub/sub for large fleets.
- **Beyond livekit-server.** MoveParticipant and ForwardParticipant across cores
  and nodes, media after a WHIP ICE restart, and a TURN server that isn't an open
  relay.
- **Production hardening.** Graceful drain, split-brain eviction, connection
  limits, request deadlines, bounded webhook queues, and Prometheus metrics to
  alert on.
- **Builds.** Static (musl) and glibc 2.28+ Linux executables for x86_64 and
  aarch64, with checksums and separate debug info; an
  [install script](/docs/installation/#install-script); multi-arch
  [Docker images](/docs/installation/#docker-images) (`sockudo/crabkit`,
  `ghcr.io/sockudo/crabkit`); Kubernetes and systemd files.

### Fixed

- Reliable data sent to a participant right after its subscriber connection came
  up could be dropped before the data channel opened. Server-initiated
  `PerformRpc` then failed with RPC error 1501 (connection timeout). Reliable data
  is now queued until the channel opens.

### Known limitations

- Linux only (io_uring, kernel 5.19+ recommended).
- Media ports are per core; open a range as wide as your core count.
- Config keys under `crabkit:` may still change before 1.0.
