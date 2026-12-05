---
title: Known differences
description: Behaviours where crabkit deliberately differs from livekit-server.
---

Everything a client or backend can observe is meant to match livekit-server. These
are the exceptions, each one deliberate.

| | livekit-server | crabkit |
|---|---|---|
| `MoveParticipant` / `ForwardParticipant` | `not implemented` (LiveKit Cloud only) | Implemented, on one node and across nodes ([details](/docs/move-forward/)) |
| WHIP ICE restart | Media doesn't resume after the restart | Media resumes |
| Embedded TURN relay targets | Any public address | Only this node's own media sockets ([details](/docs/networking/#not-an-open-relay)) |
| Media ports | One UDP port | One UDP and one ICE-TCP port per core ([details](/docs/migrating/#what-changes-ports)) |
| `NodeStats` system packet counts | Read from the network interface's queueing discipline | Counted on crabkit's media sockets |
| Platforms | Linux, macOS, Windows | Linux (io_uring, production); macOS on Apple Silicon for development and testing |
| Config file format | YAML | YAML or TOML |
| Cross-node signaling between crabkit nodes | psrpc relay over Redis | Direct node-to-node forwarding, psrpc as fallback ([details](/docs/clustering/)) |
| Redis layout | LiveKit's keys | LiveKit's keys by default; optional native keyspace for crabkit-only clusters |

Found another difference? It's probably a bug.
[Open an issue](https://github.com/sockudo/crabkit/issues) with the request, what
livekit-server does and what crabkit does.
