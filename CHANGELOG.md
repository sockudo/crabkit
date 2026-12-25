# Changelog

All notable changes to crabkit are recorded here. crabkit follows
[Semantic Versioning](https://semver.org/); before 1.0, minor releases may change
`crabkit:` config keys and behaviour.

## Unreleased

### Changed

- Media shards now run on single-threaded Tokio runtimes. A separate
  multithreaded runtime runs Axum, redis-rs and webhook delivery. Containers
  built from source can use the default seccomp profile.
- A configured Redis endpoint must be reachable at startup, including in
  standalone mode. Check connectivity before replacing a running node.

### Added

- [Redis and Valkey mutual TLS](README.md#redis-and-valkey-tls) for the server
  and `list-nodes`. Plaintext remains the default.
- `install.sh`: `curl -fsSL https://crabkit.sockudo.io/install.sh | sh` installs
  the latest (or a given) release for the host's architecture after checking it
  against `SHA256SUMS`. Attached to each release.
- Multi-arch Docker images (`linux/amd64`, `linux/arm64`) of each release's
  static binary on distroless: `sockudo/crabkit` on Docker Hub and
  `ghcr.io/sockudo/crabkit`, tagged with the version, the minor line and
  `latest`. Built by `.github/workflows/docker.yml` after each release, and
  published for v0.1.0 as well.

### Fixed

- Audio sent in RED (Opus with redundancy, which libwebrtc and the LiveKit
  SDKs use by default) reached subscribers as undecodable "Opus": the RED
  payload type was not recognised, so RED payloads went out under the Opus
  payload type and subscribers decoded silence. A subscriber that negotiated
  RED now gets the RED packets as sent; one that did not gets their primary
  Opus frames, as with livekit-server.
- The publisher answer no longer asks for RED on a track published with
  `disable_red` (which the LiveKit SDKs set for every end-to-end encrypted
  track): such tracks are sent as plain Opus, as with livekit-server.

## [0.1.0] - 2026-12-05

The first public release: a LiveKit-compatible WebRTC SFU, rewritten in Rust.
Documentation: <https://crabkit.sockudo.io>.

### Added

- Drop-in compatibility with livekit-server: config file (YAML, plus TOML),
  CLI flags and `LIVEKIT_*` variables, access tokens (HS256, EdDSA), signaling
  (`/rtc` dual-PC and `/rtc/v1` single-PC, protobuf and JSON), the Twirp
  RoomService (protobuf and JSON) and signed webhooks.
- Thread-per-core runtime on io_uring (compio), sans-IO WebRTC (str0m),
  multi-core fan-out with `Arc`-shared packets, one UDP and ICE-TCP port per
  core, and `sendmmsg` batched transmit.
- Media: simulcast with keyframe switching, backup codecs, dynacast, TWCC-driven
  layer allocation, stream pause/resume, subscription permissions, connection
  quality (LiveKit's E-model), active speaker detection.
- Data: reliable and lossy data channels, data tracks, data blobs, participant
  RPC and server-initiated `PerformRpc`.
- MoveParticipant and ForwardParticipant, on one node and across nodes over
  forward links.
- LiveKit Agents (`/agent`, AgentDispatchService, cluster-wide dispatch),
  egress, ingress and SIP services, and WHIP (`/whip/v1`, RFC 9725).
- Embedded TURN over UDP and TLS (relays only to the node's own media sockets).
- Clustering over Redis standalone, Cluster and Sentinel (RESP3), psrpc
  compatible with `livekit/psrpc` v0.8.x, direct node-to-node forwarding with
  psrpc fallback, mixed clusters with livekit-server, and an optional native
  keyspace with sharded pub/sub (`crabkit.cluster_keyspace: native`).
- Production hardening: graceful drain, split-brain eviction, connection and
  per-IP limits, HTTP deadlines, bounded webhook queues, `/healthz` and
  `/readyz`, Prometheus metrics.
- Release builds for x86_64 and aarch64 (glibc 2.28+ and static musl), a
  distroless container image, Kubernetes and systemd deployment files.
- Benchmarks against livekit-server (`bench/`): at 250 subscribers, 2.8× lower
  median latency, 13% less CPU time and half the memory on the same 4 cores.

### Fixed

- Reliable data sent before a server-created data channel opened was dropped
  instead of queued, so a `PerformRpc` right after a participant's subscriber
  connection came up could fail with RPC error 1501 (connection timeout).

[0.1.0]: https://github.com/sockudo/crabkit/releases/tag/v0.1.0
