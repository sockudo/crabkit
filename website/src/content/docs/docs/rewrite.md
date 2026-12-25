---
title: What the rewrite changes
description: How crabkit differs from livekit-server under the hood, and what stays identical.
---

crabkit is a rewrite of a LiveKit server in Rust, starting from the wire protocol.
It shares no code with livekit-server except LiveKit's protobuf definitions, which
it compiles from [livekit/protocol](https://github.com/livekit/protocol).

The goal is compatibility on the outside and a different engine on the inside.

## Identical on the outside

These are treated as hard constraints: if crabkit behaves differently from
livekit-server here, it is a bug.

- Configuration (`livekit.yaml`), CLI flags and `LIVEKIT_*` variables.
- Access tokens and grants (HS256 and EdDSA).
- Client signaling: `/rtc` (two peer connections) and `/rtc/v1` (one peer
  connection), protobuf and JSON WebSocket modes.
- The Twirp server API (protobuf and JSON), error codes and RPC timeouts.
- Webhooks (signed protojson).
- Redis key layout and psrpc, so crabkit and livekit-server nodes can share a
  cluster, and LiveKit's egress, ingress, SIP and Agents workers talk to crabkit.

## Different on the inside

| | livekit-server | crabkit |
|---|---|---|
| Language | Go, garbage collected | Rust, no garbage collector |
| Concurrency | Goroutines over shared memory, with locks | Thread-per-core: one pinned [Tokio](https://tokio.rs/) runtime per core, nothing shared on the media path |
| Network I/O | Go netpoller (epoll) | Tokio receive, `sendmmsg` transmit, one syscall per 64 packets |
| WebRTC | [pion](https://github.com/pion/webrtc) | [str0m](https://github.com/algesten/str0m), a sans-IO WebRTC stack |
| Fan-out | Per-subscriber writes | A packet crosses to each other core once as an `Arc`; each core encrypts for its own subscribers |
| Media ports | One UDP port, muxed | One UDP port (and ICE-TCP port) per core |
| WebSocket | gorilla/websocket | [sockudo-ws](https://github.com/sockudo/sockudo-ws) |
| Redis | go-redis | redis-rs with TLS, Cluster, Sentinel, sharded pub/sub |
| Cross-node forwarding | psrpc over Redis | Direct node-to-node HTTP and layer-4 WebSocket splicing, falling back to psrpc |

### Thread-per-core

Each core runs one pinned media runtime with a UDP port and the rooms
hashed to it. The Axum control pool routes WebSockets to the owning
core before the HTTP upgrade completes. Cores talk over a lock-free
mesh of channels, but the media path itself never takes a lock.

### Sans-IO WebRTC

str0m is a WebRTC implementation with no I/O and no threads: crabkit feeds it
packets and timestamps and gets packets and events back. That makes the media
engine a plain state machine per core, which is what thread-per-core needs, and
it makes the engine testable without sockets.

### Fan-out across cores

A room starts on one core. Once it has more than `crabkit.fanout_threshold`
(default 16) local subscribers, new subscriber sessions go to the least-loaded
core. Each packet then crosses to each other core once, as a shared `Arc<[u8]>`,
and every core encrypts and sends to its own subscribers in parallel. Only the
per-subscriber SRTP serialization copies the payload.

This is where most of the [benchmark](/docs/benchmarks/) gap at large rooms comes
from.

### Clustering without a hop through Redis

livekit-server relays signaling for rooms on other nodes over psrpc (Redis
pub/sub). crabkit nodes forward straight to each other's HTTP port instead:
WebSocket signaling is spliced at layer 4 and Twirp calls are forwarded, with no
per-message work and nothing passing through Redis. If the other node can't be
reached directly, crabkit falls back to psrpc, which is also what it speaks to
livekit-server nodes.

## Things crabkit adds

- **[MoveParticipant and ForwardParticipant](/docs/move-forward/)**, which
  open-source livekit-server answers with `not implemented`.
- **A [native Redis keyspace](/docs/clustering/#redis-keyspaces)** that spreads
  rooms across Redis Cluster shards and uses sharded pub/sub, for larger fleets.
- **Media after a WHIP ICE restart.** In livekit-server, media doesn't resume.
- **A TURN server that isn't an open relay** (see [Networking](/docs/networking/)).

## Trade-offs

- **Linux only.** The media engine uses Linux timerfd and sendmmsg. Use a Linux VM or container for local development on those systems.
- **Per-core ports.** You open a port range as wide as your core count instead of
  one port.
- **Young.** livekit-server has years of production use; crabkit is at 0.1. The
  [test matrix](/docs/compatibility/) is broad, but run it in staging first.
