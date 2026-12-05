---
title: Release notes
description: What's in each crabkit release.
---

## 0.1.0

The first public release of crabkit: a LiveKit-compatible WebRTC SFU, rewritten
in Rust.

Download it from the [GitHub release](https://github.com/sockudo/crabkit/releases/tag/v0.1.0); the full list of changes is in the
[changelog](https://github.com/sockudo/crabkit/blob/main/CHANGELOG.md).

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
  aarch64, and a macOS executable for Apple Silicon (development and testing),
  with checksums and separate debug info; an
  [install script](/docs/installation/#install-script); multi-arch
  [Docker images](/docs/installation/#docker-images) (`sockudo/crabkit`,
  `ghcr.io/sockudo/crabkit`); Kubernetes and systemd files.

### Fixed

- Reliable data sent to a participant right after its subscriber connection came
  up could be dropped before the data channel opened. Server-initiated
  `PerformRpc` then failed with RPC error 1501 (connection timeout). Reliable data
  is now queued until the channel opens.

### Known limitations

- Linux is the production platform (io_uring, kernel 5.19+ recommended). macOS
  on Apple Silicon is for development and testing only; there is no Intel Mac or
  Windows build.
- Media ports are per core; open a range as wide as your core count.
- Config keys under `crabkit:` may still change before 1.0.
