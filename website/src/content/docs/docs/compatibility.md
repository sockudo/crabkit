---
title: Compatibility and testing
description: The LiveKit test suites and services crabkit is checked against, and how to run them.
---

crabkit is checked against LiveKit's own test suites and services, unmodified,
and where possible against upstream livekit-server in the same setup.

## Summary

| Area | Result |
|---|---|
| `server-sdk-go` integration tests | **30/30 pass** |
| LiveKit Python SDK (libwebrtc, the browser's WebRTC stack): simulcast, audio, data over UDP and ICE-TCP | pass |
| LiveKit Agents 1.9: automatic and explicit dispatch, single node and cluster | pass, same results as livekit-server |
| LiveKit egress, ingress and SIP workers (official images) | pass, same results as livekit-server |
| Clusters: standalone Redis, Redis Cluster, Sentinel; direct and psrpc forwarding | pass |
| Mixed crabkit and livekit-server cluster | pass |

## Full matrix

| Suite | Result |
|---|---|
| `server-sdk-go` integration tests (`integration_test.go`, `datatrack_integration_test.go`): dual- and single-PC, simulcast, backup codecs, resume and ICE restart, dynacast, E2EE, DTMF, data streams, data tracks including reconnect faults, the agent dispatch API, ForceTLS | 30/30 pass, also with every subscriber on a remote core |
| `e2e/`: RoomService, webhooks, PerformRpc, peer RPC, subscription permissions, connection quality (official SDK client, LiveKit's webhook verifier) | pass; identical results on livekit-server |
| `e2e/python`: LiveKit Python SDK (libwebrtc): real simulcast video, audio and data, over UDP and over ICE-TCP only | pass |
| `e2e/run-cluster.sh direct\|psrpc\|fallback`: two crabkit nodes; signaling forwarded to the room's owner; media, data, API and PerformRpc through either node | pass (Redis standalone, Cluster and Sentinel) |
| `e2e/run-mixed.sh`: a crabkit node and a livekit-server node in one cluster. For a room on either node: CreateRoom through the other node (`node_id`), a participant whose WebSocket lands on the other node, media and data, and the whole RoomService and AgentDispatch API through both nodes; WHIP through the other node | pass |
| `e2e/run-splitbrain.sh`: one node cut off from Redis, rooms taken over, then evicted on reconnect | pass |
| `e2e/run-shutdown.sh`: the first SIGTERM drains, the second closes rooms with `SERVER_SHUTDOWN` | pass; same behaviour as livekit-server |
| `e2e/python/run-agents.sh` and `run-agents-cluster.sh`: LiveKit Agents 1.9 workers, automatic and explicit dispatch, listing, deletion, token `roomConfig.agents`, workers on another node | pass; identical results on livekit-server |
| `e2e/run-turn.sh`: relay-only clients through the embedded TURN (UDP), TURN over TLS (allocation, relay policy, auth) | pass |
| `e2e/run-egress.sh`: LiveKit's egress worker: track egress to Ogg, room composite (Chrome) and participant egress to MP4, checked with ffprobe; auto egress; webhooks; `active_recording`; UpdateLayout; StopEgress | pass; identical results on livekit-server |
| `e2e/run-ingress.sh`: LiveKit's ingress worker: RTMP (ffmpeg), WHIP without transcoding, URL pull; Update and Delete while live; webhooks | pass; identical results on livekit-server |
| `e2e/run-sip.sh`: LiveKit's SIP service, calls looped back through it: outbound trunk to inbound trunk and dispatch rule; audio and DTMF across rooms; TransferSIPParticipant (REFER); a rejected call's SIP status in the Twirp error | pass; identical results on livekit-server |
| `TestWHIP`: publish, subscription to well-known tracks, trickle, ICE restart, DELETE | pass; same answers as livekit-server up to the restart (after an ICE restart livekit-server's media doesn't resume; crabkit's does) |
| `TestMoveParticipant`, `TestForwardParticipant`, `TestMixedCluster/move-*` and `forward-*`: in place, by reconnect, across cores and across nodes over forward links, including simulcast, active speaker, data and RPC both ways | pass; livekit-server answers `not implemented` to the calls themselves |
| psrpc interop with LiveKit's own code: egress (psrpc v0.8.0), ingress and SIP (v0.8.2) workers in both directions; livekit-server (v0.8.3) dispatching agent jobs to crabkit | pass |
| Shared state: SIP trunks and rules and ingress written through crabkit read back through livekit-server on the same Redis, and the reverse | pass |
| `crabkit list-nodes` against `livekit-server list-nodes` on a mixed cluster and under load | identical tables |
| `crabkit-redis` and `crabkit-psrpc` live tests: cluster routing and a live slot migration, Sentinel failover, claimed queue RPCs across two servers, recovery after pub/sub connections are killed | pass |
| Workspace unit tests and protocol fuzzers | pass |

## Valkey with mandatory client certificates

Run `e2e/run-valkey-mtls.sh` from the repository root with OpenSSL and a
TLS-enabled `valkey-server` on your path. The script generates temporary
certificates and starts an isolated Valkey instance on loopback. Set
`VALKEY_TLS_PORT` if port 16479 is in use.

The test checks commands and pub/sub with mutual TLS. It also checks that
a missing client identity, an untrusted CA, a mismatched server name or IP,
and a plaintext connection cannot complete a command. The script runs the
integration case that a normal workspace test skips.

## Run them yourself

```sh
cargo test --workspace

e2e/run.sh                                  # RoomService, webhooks, RPC, permissions, WHIP, move/forward
e2e/run-cluster.sh [direct|psrpc|fallback]  # two crabkit nodes over Redis
e2e/run-mixed.sh                            # crabkit + livekit-server in one cluster
e2e/run-splitbrain.sh                       # one node cut off from Redis
e2e/run-shutdown.sh                         # graceful drain / SERVER_SHUTDOWN
e2e/run-turn.sh                             # embedded TURN
e2e/run-forcetls.sh                         # ForceTLS ICE fallback
e2e/run-egress.sh                           # LiveKit's egress worker
e2e/run-ingress.sh                          # LiveKit's ingress worker
e2e/run-sip.sh                              # LiveKit's SIP service
e2e/python/run.sh                           # libwebrtc (Python SDK)
e2e/python/run-agents.sh                    # LiveKit Agents
```

The egress, ingress and SIP suites run LiveKit's worker images with podman and
need Redis on 6379. `e2e/run-cluster.sh` takes `KEYSPACE=native` and
`REDIS_CLUSTER=host:port,...`.

LiveKit's SDK integration suite runs against a `crabkit --dev`:

```sh
cd server-sdk-go && LIVEKIT_KEYS="devkey: secret" go test -skip TestForceTLS .
```
