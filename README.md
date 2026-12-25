<p align="center">
  <img src="assets/icon.svg" width="96" height="96" alt="crabkit">
</p>

<h1 align="center">crabkit</h1>

<p align="center">
  <b>A drop-in, LiveKit-compatible SFU written in Rust.</b><br>
  Thread-per-core media on Tokio · sans-IO WebRTC · works with the official LiveKit SDKs
</p>

<p align="center">
  <a href="https://crabkit.sockudo.io"><b>Website and docs</b></a> ·
  <a href="https://crabkit.sockudo.io/docs/quick-start/">Quick start</a> ·
  <a href="https://crabkit.sockudo.io/docs/benchmarks/">Benchmarks</a> ·
  <a href="https://github.com/sockudo/crabkit/releases">Download</a>
</p>

<p align="center">
  <a href="LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue.svg"></a>
  <img alt="Status: early-stage" src="https://img.shields.io/badge/status-early--stage-orange.svg">
  <img alt="Platform: Linux" src="https://img.shields.io/badge/platform-linux-lightgrey.svg">
  <a href="https://github.com/sockudo"><img alt="Part of the Sockudo family" src="https://img.shields.io/badge/family-sockudo-8A2BE2.svg"></a>
</p>

---

crabkit is a WebRTC media server that speaks LiveKit's protocol. It uses the same
**config file, CLI flags, environment variables, ports, tokens, signaling, Twirp
API and webhooks** as `livekit-server`, so you can swap the binary and keep your
clients, backend and infrastructure as they are.

Each media shard runs [str0m](https://github.com/algesten/str0m) on a dedicated
[Tokio](https://tokio.rs/) thread. A multithreaded Tokio runtime handles Axum
HTTP routes, Redis connections and webhook delivery.

> [!WARNING]
> **Early-stage (v0.1).** crabkit passes LiveKit's own integration suites (see
> [Compatibility](#compatibility)), but it is young. Config keys under
> `crabkit:`, behaviour and internals may still change. Try it in staging
> before you put it in front of users.

## Why crabkit

- **Drop-in.** Point it at your existing `livekit.yaml`. Client SDKs, server
  SDKs, Agents, and the egress, ingress and SIP workers all work unchanged.
- **Shard-local media.** Each core runs its own Tokio
  runtime, UDP port and rooms. Large rooms spread their subscribers across
  cores, and each packet crosses cores once per core as a shared `Arc`.
- **Mixes with livekit-server.** crabkit and livekit-server nodes can share one
  Redis and serve each other's rooms, so you can migrate one node at a time.
- **Tested against LiveKit's own suites.** It passes `server-sdk-go`'s
  integration tests unmodified, plus end-to-end runs with LiveKit's egress,
  ingress, SIP and Agents.

## Benchmarks

See the [Tokio and Compio comparison](bench/tokio.md) for measurements of the
current media runtime and instructions for reproducing the test.

The following results are for **crabkit 0.1.0 on Compio**. At 250 subscribers
in one room, that release had **2.8× lower median latency**, a
**2.9× lower p99**, **13% less CPU time** and **half the memory** of
livekit-server on the same 4 cores. Join time is on par.

One publisher sends VP8-framed RTP at 240 pkt/s × 1200 B to N subscribers in a
single room. Latency is the one-way time from publisher write to subscriber
read, measured on the same clock. Hardware: one Ryzen 9 7950X (16 cores, 32
threads). The server is pinned to 4 hardware threads and the clients (Go SDK,
pion) to the other 28.

| Subscribers | Latency p50 / p99, crabkit | Latency p50 / p99, livekit | CPU seconds, crabkit / livekit | Peak RSS, crabkit / livekit |
|---:|---|---|---|---|
| 20  | **0.58 / 1.26 ms** | 0.66 / 1.29 ms | **0.88** / 1.15 | – |
| 100 | **0.98 / 1.94 ms** | 2.59 / 5.22 ms | **3.55** / 4.32 | – |
| 250 | **2.30 / 4.6 ms**  | 6.49 / 13.5 ms | **9.0** / 10.4  | **308** / 655 MB |

Sequential join latency (`bench/cmd/jointime`) is 12.6 ms for crabkit and
11.6 ms for livekit.

**Allocators.** At 250 subscribers, mimalloc v3 and jemalloc were within noise
of each other, and snmalloc used about 9% more CPU. mimalloc is the default.
Switch with `--no-default-features --features jemalloc` (or `snmalloc`).

<details>
<summary>Reproduce</summary>

```sh
cargo build --release -p crabkit-server && cp target/release/crabkit target/release/crabkit-mimalloc
cd bench && go build -o bin/latency ./cmd/latency
./run.sh crabkit-mimalloc latency --subscribers 250
./run.sh livekit latency --subscribers 250   # needs livekit-server on PATH
```

`bench/run.sh` pins the server to `SERVER_CPUS` (default `0-3`) and the clients
to `CLIENT_CPUS` (default `4-31`). It prints server CPU seconds, average CPU and
peak RSS.
</details>

## Quick start

**Requirements:** Linux on x86_64 or
aarch64. x86_64 builds target x86-64-v3 (AVX2; set in `.cargo/config.toml`).

Install the latest release (detects the architecture, verifies the checksum):

```sh
curl -fsSL https://crabkit.sockudo.io/install.sh | sh
crabkit --dev
```

For a container built from this checkout, use the default seccomp profile.

```sh
docker build -t crabkit:local .
docker run --rm --network host crabkit:local --dev
```

For the published 0.1.0 image, follow the
[versioned deployment instructions](https://github.com/sockudo/crabkit/tree/v0.1.0/deploy).

[Releases](https://github.com/sockudo/crabkit/releases) also have the executables
for `x86_64` and `aarch64`, linked against glibc 2.28+ or fully static (musl), with
`SHA256SUMS`.

Build from source with the current stable Rust toolchain.

```sh
git clone https://github.com/sockudo/crabkit && cd crabkit
cargo build --release -p crabkit-server

# development mode: API key "devkey", secret "secret", like `livekit-server --dev`
./target/release/crabkit --dev
```

Mint a token and connect any LiveKit client to `ws://localhost:7880`:

```sh
./target/release/crabkit --dev create-join-token --room demo --identity alice
```

For production, use your existing LiveKit config:

```sh
./target/release/crabkit --config livekit.yaml
```

## Migrating from livekit-server

Most deployments need no changes. The command line is livekit-server's:

- **Base flags:** `--config`, `--config-body`, `--key-file`, `--keys`,
  `--region`, `--node-ip`, `--udp-port`, `--redis-host`, `--redis-password`,
  `--turn-cert`, `--turn-key`, `--bind` and `--dev`, each with its `LIVEKIT_*`
  environment variable.
- **Every scalar config key** is also a flag and a variable
  (`--rtc.tcp_port 7881`, `LIVEKIT_ROOM_EMPTY_TIMEOUT=60`).
  `crabkit help-verbose` lists them.
- **Subcommands:** `generate-keys`, `ports`, `list-nodes`, `help-verbose`,
  `create-join-token`.

**What changes: ports.** Each core gets its own media ports, starting at
`rtc.udp_port` (UDP, default 7882) and `rtc.tcp_port` (ICE-TCP, default
7881). Open a range as wide as your core count. `crabkit ports` prints the
exact ranges:

```
$ crabkit --dev ports
TCP Ports
7880 - HTTP service
7881-7912 - ICE/TCP
UDP Ports
7882-7913 - ICE/UDP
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

### Shard and cluster settings

```yaml
crabkit:
  threads: 0                   # shards; 0 = one per core
  pin_threads: true
  fanout_threshold: 16         # local subscribers per room before spreading across cores
  cluster_forwarding: direct   # or psrpc: reach other nodes only through Redis
  advertise_address: ""        # host:port other crabkit nodes forward to (default: bind/node IP + port)
  # production hardening (defaults shown)
  max_drain_time: 0s           # SIGTERM drain limit before rooms close (0 = until empty)
  node_dead_after: 10s         # heartbeat age after which a node's rooms are reassigned
  node_cpu_limit: 0.9          # new rooms avoid nodes above this CPU load
  max_connections_per_shard: 0 # 0 = 90% of the fd limit, split across cores
  max_connections_per_ip: 0    # 0 = unlimited
  http_idle_timeout: 120s     # header wait is capped by http_request_timeout
  http_request_timeout: 30s   # header and body stages each have a deadline
  cluster_keyspace: livekit    # or native: crabkit-only Redis layout that scales across Redis Cluster shards
```

Config files can also be TOML (`livekit.toml`, or a TOML `LIVEKIT_CONFIG`
body); YAML stays the default.

For running a fleet (container image, Kubernetes, systemd, host tuning,
health checks, failure behaviour, alerts), see
[deploy/README.md](deploy/README.md).

As in LiveKit, the server runs full ICE unless `rtc.use_ice_lite: true` is set.

For a gradual rollout, add crabkit nodes to your existing Redis-backed
livekit-server cluster. See [Clustering](#clustering).

## Features

### Rooms and media

- **Signaling:** `/rtc` (dual peer connection) and `/rtc/v1` / `join_request`
  (single peer connection, `media_sections_requirement`). Join, resume, leave,
  trickle, ping/pong, metadata and attribute updates, `SimulateScenario`,
  protobuf and JSON WebSocket modes, refresh tokens.
- **Media:** publish (including backup codecs) and subscribe. Simulcast layers
  switch on keyframes, with seq/timestamp munging. Also dynacast
  (`SubscribedQualityUpdate` / `SubscribedAudioCodecUpdate`), TWCC-driven
  layer allocation, padding-on-mute blank frames, PLI forwarding, and
  active-speaker detection using LiveKit's algorithm.
- **Stream state:** with `rtc.congestion_control.allow_pause`, video that a
  subscriber's bandwidth estimate cannot carry is paused, then resumed with
  headroom and a keyframe. Changes are reported via `StreamStateUpdate`.
- **Subscription permissions:** publishers can restrict who subscribes
  (`SubscriptionPermission`). Denied subscribers get
  `SubscriptionPermissionUpdate` and are subscribed automatically once
  granted.
- **Connection quality:** LiveKit's E-model scorer (codec loss weights, RTT,
  fast-down/slow-up smoothing), fed by RTCP stats from both peer connections,
  including subscriber sessions hosted on other cores.

### Data

- **Data channels:** reliable and lossy, with sender stamping, destination
  routing, nonce dedupe and buffering until the channels open.
- **Data tracks:** publish and unpublish with LiveKit's validation (handles,
  names, encodings, schemas), explicit or automatic subscription,
  per-subscriber handles (`DataTrackSubscriberHandles`), forwarding that
  rewrites only the 2-byte handle, and subscription permissions. Data blobs
  (`StoreDataBlob` / `GetDataBlob`) are behind `enable_participant_data_blob`,
  as in LiveKit.

### Server APIs

- **RoomService (Twirp):** Create/List/Delete room; List/Get/Remove/Update
  participant; MutePublishedTrack, UpdateSubscriptions, SendData,
  UpdateRoomMetadata, and PerformRpc with LiveKit's ack/response timeouts and
  RPC error codes. Protobuf and JSON, with JSON in Twirp's snake_case dialect.
- **Webhooks:** signed protojson payloads for room, participant, track,
  egress and ingress events.
- **Auth:** JWT HS256 and EdDSA tokens with LiveKit grant semantics.
- **Metrics:** Prometheus on `prometheus_port`, including connection,
  webhook, Redis and `process_*` metrics.
- **Health:** `/healthz` (liveness) and `/readyz` (readiness: 503 while
  draining or while the cluster heartbeat fails).

<details>
<summary><b>MoveParticipant and ForwardParticipant</b>: LiveKit Cloud's room-to-room APIs, which open-source livekit-server doesn't implement</summary>

Both need `roomAdmin` for the source room and the `destinationRoom` grant.

- **Move:** the participant leaves its room and joins the destination with its
  tracks. It gets a `RoomMovedResponse` with the new room, a token for it and
  its participants. If both rooms are on the same core, this happens in place,
  without reconnecting. Otherwise, including when the destination is on
  another crabkit or livekit-server node, the client gets the same response and
  a reconnect request, and rejoins the destination.
- **Forward:** a mirror of the participant appears in the destination room
  (same sid, identity and tracks; kind detail `FORWARDED`). It follows the
  source's changes, data messages and speaking state, and leaves when the
  source does. Removing the mirror ends the forward. Data sent to the mirror
  reaches the source, so RPC works in both directions between the rooms, and
  PerformRpc to the mirror runs against the source. Room-wide broadcasts in
  the destination stay there.

  On one node, media reaches the destination's core over the fan-out relay. To
  another crabkit node, it travels over a **forward link**, like LiveKit
  Cloud's relayed tracks:
  - The source core opens a TCP connection to the destination node's HTTP
    port: an upgrade to `/crabkit/link`, authorized with a token from the
    cluster's API keys. The connection lands on the destination room's core.
  - There, the mirror publishes real local tracks fed from the link, so
    simulcast selection, dynacast, active speaker and subscription
    permissions work as for any other publisher.
  - The source treats the link as one more subscriber of each forwarded track.
    Packets flow only while the destination has subscribers. Keyframe
    requests, and the layers the destination needs, come back over the link.
  - The nodes must be able to reach each other directly. If they can't,
    ForwardParticipant answers `unavailable: destination node unreachable`.
</details>

### LiveKit ecosystem

- **Agents:** LiveKit Agents workers connect on `/agent` (protobuf or JSON
  frames). Supported: registration, availability, assignment with a minted
  agent token, job status, load-weighted worker choice, and termination when
  the agent leaves. Room, publisher and participant jobs all work. Dispatches
  come from the room or token `agents` config (default: unnamed agents) or from
  the `AgentDispatchService` API (Create/Delete/List). With Redis, dispatch is
  cluster-wide over psrpc, as in livekit-server (`AgentInternal`), so a room's
  jobs reach workers on any node.
- **Egress:** `livekit.Egress` (every `Start*Egress`, UpdateLayout,
  UpdateStream, ListEgress, StopEgress; `roomRecord` grant) drives LiveKit's
  egress workers. Auto egress from `RoomEgress` (room composite, participant,
  track) can come from CreateRoom or a token's `roomConfig`. State lives in
  Redis under LiveKit's keys.
- **Ingress:** `livekit.Ingress` (Create/Update/List/Delete; `ingressAdmin`)
  with LiveKit's validation, `ingress:` config, IOInfo methods and webhooks.
  LiveKit's `WATCH` transactions become Lua compare-and-set scripts, so Redis
  Cluster works.
- **SIP:** `livekit.SIP` inbound and outbound trunks (and legacy trunks) and
  dispatch rules (direct, individual, callee; PINs), with LiveKit's validation
  and conflict checks. CreateSIPParticipant and TransferSIPParticipant work,
  as do trunk authentication and dispatch-rule evaluation for the SIP service.
  Twirp errors keep the SIP status, so `SIPStatusFrom` works in the SDKs.
- **WHIP:** `/whip/v1` (RFC 9725) with one-shot signaling, subscription to
  well-known tracks (`X-LiveKit-ClientInfo`), `PATCH` trickle, ICE restart
  (`If-Match: *`) and `DELETE`. The ingress service uses it for WHIP without
  transcoding.

<details>
<summary>More detail on egress, ingress, SIP and WHIP</summary>

- **Egress:** egress state lives in Redis under LiveKit's keys (`egress`,
  `egress:room:*`, `ended_egress`, swept after 24 h). The
  `egress_started/updated/ended` webhooks also go to a request's own
  `webhooks`. As in livekit-server, if a room composite cannot start,
  CreateRoom fails within the psrpc timeout (the room stays created), while a
  join whose token asks for one goes ahead without it. Recorders set the
  room's `active_recording` and bypass subscription permissions.
- **Ingress:** state uses LiveKit's `{ingress}` keys. Compare-and-set scripts
  touch keys in the same hash slot, so Redis Cluster works.
- **SIP:** trunks and rules are stored in LiveKit's `sip_*` hashes. Trunks
  match by number, allowed numbers and source address. Rules are applied by
  priority, with LiveKit's room naming and `sip.*` participant attributes.
  Grants are `sip.admin` and `sip.call`. psrpc errors keep their details:
  Twirp errors carry `error_details` and the SIP status meta.
- **WHIP:** tracks are taken from the offer's m-lines. With
  `subscribedParticipantTrackNames`, the answer waits until those tracks are
  available. `PATCH` trickle checks the ICE session, bundle mid and
  credentials. An ICE restart keeps the server's credentials, like pion.
  Deleting a session twice returns livekit-server's `404 no response from
  servers`. The ingress service gets `WHIPRTCConnectionNotify` reports.
</details>

### Networking

- **Transport:** ICE over UDP and ICE-TCP (RFC 6544 passive candidates, RFC
  4571 framing on `rtc.tcp_port + shard`), with `rtc.force_tcp`.
- **ICE fallback:** `SwitchCandidateProtocol(TLS)` makes the participant's next
  join TURN/TLS-only with `force_relay`, as in LiveKit.
- **Embedded TURN** (`turn.enabled`): UDP and TLS, or plain TCP behind a TLS
  load balancer with `external_tls`. Each participant gets credentials in its
  join and reconnect ICE servers, derived statelessly from the API secret.
  They expire for new allocations only, as in LiveKit, and each user is
  limited to 12 allocations. Each core runs its own TURN server on a shared
  `SO_REUSEPORT` port, with its own slice of the relay range.
- **Not an open relay:** TURN relays may only target this node's media
  sockets. LiveKit also relays to any public address; crabkit doesn't, and it
  works on private networks without an allowlist.

### Clustering

- **Multi-node over Redis**, using LiveKit's key layout (`nodes`,
  `room_node_map`, `rooms`, `room_participants:<room>`), including node stats:
  CPU load, load averages and memory, and LiveKit's rate windows
  (`node_stats.*`). Rooms on dead nodes are reassigned, and CreateRoom honours
  `node_id`.
- **Direct forwarding between crabkit nodes:** a request for a room owned by
  another node goes straight to that node's HTTP port. WebSocket signaling is
  spliced at layer 4 and Twirp calls are forwarded, with no per-message work
  and nothing passing through Redis. If that port can't be reached (the
  connect fails or takes over 1 s; retried after 10 s), the node falls back to
  psrpc. `cluster_forwarding: psrpc` always uses psrpc.
- **Mixed clusters with livekit-server:** crabkit serves what livekit-server
  expects from a room's node: `Signal.RelaySignal` (sequenced, retried
  batches), `RoomManager.CreateRoom`, the per-room `Room` and
  `AgentDispatchInternal` topics, the per-participant `Participant` and
  `WHIPParticipant` topics, and `WHIP.Create`. It calls the same services for
  rooms on livekit-server nodes, so WebSocket sessions, RoomService,
  AgentDispatch, egress UpdateLayout, SIP transfer and WHIP all work through
  any node.
- **Redis client:** standalone, **Cluster** (hash slots, `MOVED`/`ASK`) and
  **Sentinel** (primary watch with failover). Standalone commands negotiate RESP3 with
  RESP2 fallback. Cluster subscriptions use RESP3.
- **psrpc:** LiveKit's RPC framework over Redis pub/sub, wire-compatible with
  `livekit/psrpc` v0.8.x. It supports requests, claims and affinity bidding,
  queue RPCs (deduplicated with psrpc's `SET NX` lock), multi RPCs, streams,
  gzipped payloads and LiveKit's retry policies.

### Operations

- **Graceful shutdown:** the first SIGINT/SIGTERM marks the node
  `SHUTTING_DOWN` and waits for participants to leave. A second signal closes
  every room with `SERVER_SHUTDOWN`. The node then removes itself from Redis.
- **Port safety:** like livekit-server, crabkit refuses to start when its
  ports are taken (`bind: address already in use`). Its cores share ports with
  `SO_REUSEPORT`, which on its own would let a second process bind the same
  port and silently take part of the traffic.
- **`list-nodes`:** gives the same table as livekit-server (CPU, memory, load,
  bytes and packets per second), including on mixed clusters.

## Compatibility

crabkit is checked against LiveKit's own test suites and services, unmodified,
and where possible against upstream livekit-server in the same setup:

| Area | Result |
|---|---|
| `server-sdk-go` integration tests | **30/30 pass** |
| LiveKit Python SDK (libwebrtc, the browser's WebRTC stack): simulcast, audio, data over UDP and ICE-TCP | pass |
| LiveKit Agents 1.9: automatic and explicit dispatch, single node and cluster | pass, same results as livekit-server |
| LiveKit egress, ingress and SIP workers (official images) | pass, same results as livekit-server |
| Clusters: standalone Redis, Redis Cluster, Sentinel; direct and psrpc forwarding | pass |
| Mixed crabkit and livekit-server cluster | pass |

<details>
<summary>Full test matrix</summary>

| Suite | Result |
|---|---|
| `server-sdk-go` integration tests (`integration_test.go`, `datatrack_integration_test.go`) | 30/30 pass (dual- and single-PC, simulcast, backup codecs, resume/ICE restart, dynacast, E2EE, DTMF, data streams, data tracks incl. reconnect faults, agent dispatch API, **ForceTLS** via `e2e/run-forcetls.sh`); also with every subscriber on a remote core |
| `e2e/` RoomService, webhooks, PerformRpc, peer RPC, subscription permissions, connection quality (official SDK client, LiveKit's webhook verifier) | pass; identical results on upstream livekit-server |
| `e2e/python`: LiveKit Python SDK (**libwebrtc**, the browser stack): real simulcast video + audio + data, over UDP and ICE-TCP only | pass |
| `e2e/run-cluster.sh`: two nodes sharing Redis; signaling forwarded to the room's owner; media, data, API and PerformRpc through either node | pass (Redis standalone, Cluster and Sentinel) |
| `e2e/run-cluster.sh direct\|psrpc\|fallback`: `TestClusterTwoNodes` and `TestMixedCluster` between two crabkit nodes, forwarding directly, always over psrpc, or falling back to psrpc because one node advertises a closed port | pass |
| `e2e/run-shutdown.sh`: first SIGTERM drains, second closes rooms with `SERVER_SHUTDOWN` | pass; same behaviour as upstream livekit-server |
| `e2e/python/run-agents.sh`: **LiveKit Agents** 1.9 workers: automatic dispatch, explicit `AgentDispatchService` dispatch, listing, deletion, token `roomConfig.agents` | pass; identical results on upstream livekit-server |
| `e2e/python/run-agents-cluster.sh`: the same with the workers on node B and the room on node A (dispatch and termination over psrpc) | pass; identical results on two upstream livekit-server nodes |
| `e2e/run-turn.sh`: relay-only clients through the embedded TURN (UDP), TURN over TLS (allocation, relay policy, auth) | pass |
| `crabkit-redis` live tests: cluster routing plus a live slot migration (`MOVED`), and a Sentinel failover | pass |
| `crabkit-psrpc` live tests over Redis: claimed queue RPCs across two servers (one handles each request), affinity bidding, multi RPCs, error codes, recovery after the pub/sub connections are killed | pass |
| psrpc interop with LiveKit's own code: egress (psrpc v0.8.0), ingress and SIP (v0.8.2) workers in both directions; upstream livekit-server (v0.8.3) dispatching agent jobs to crabkit's `AgentInternal` handler | pass |
| Shared state: SIP trunks/rules and ingress written through crabkit read back through upstream livekit-server on the same Redis, and the reverse | pass |
| `e2e/run-egress.sh`: LiveKit's **egress** worker (`livekit/egress` image) over psrpc: track egress to Ogg, room composite (Chrome) and participant egress to MP4, checked with ffprobe; auto track egress from `RoomEgress`; webhooks; `active_recording`; UpdateLayout; StopEgress | pass; identical results on upstream livekit-server |
| `e2e/run-egress.sh` `TestAutoParticipantEgress`, `TestRoomCompositeFromConfig`: participant egress on first publish; a room composite from CreateRoom and from a token's `roomConfig` | pass; identical results on upstream livekit-server |
| `e2e/run-sip.sh`: LiveKit's **SIP** service (`livekit/sip` image), calls looped back through the worker: outbound trunk → inbound trunk + dispatch rule → second room; SIP participant kind and `sip.*` attributes on both legs, audio and DTMF across rooms, hangup, TransferSIPParticipant (REFER), a rejected call's SIP status in the Twirp error (`SIPStatusFrom`); trunk/rule validation and conflicts | pass; identical results on upstream livekit-server |
| `e2e/run-ingress.sh`: LiveKit's **ingress** worker (`livekit/ingress` image): RTMP (ffmpeg), WHIP without transcoding (pion, via crabkit's `/whip/v1`), URL pull; media received by a subscriber; Update/Delete while live; webhooks | pass; identical results on upstream livekit-server |
| `TestWHIP` (`e2e/run.sh`): `/whip/v1` publish plus subscription to well-known tracks (`X-LiveKit-ClientInfo`), trickle (session, mid and credential checks), ICE restart, DELETE | pass; same answers as upstream livekit-server up to the restart response (after an ICE restart livekit-server's media does not resume; crabkit's does) |
| `e2e/run-mixed.sh` `TestMixedCluster`: **a crabkit node and a livekit-server node in one cluster**. For a room on either node: CreateRoom through the other node's API (`node_id`), a participant whose WebSocket lands on the other node (LiveKit's psrpc signal relay), media and data, and the whole RoomService and AgentDispatch API through both nodes (List/Get/Update/Remove participant, Mute, SendData, UpdateRoomMetadata, PerformRpc, DeleteRoom). Plus WHIP through the other node (`WHIP.Create`, `WHIPParticipant`), including ICE restart and media after it on a crabkit-owned room | pass |
| `crabkit list-nodes` / `livekit-server list-nodes` on a mixed cluster and under load | identical tables (CPU, memory, load, bytes/packets per second) |
| `TestMoveParticipant`, `TestForwardParticipant` (`e2e/run.sh`, also with `LIVEKIT_CRABKIT_THREADS=1`): move in place and by reconnect (RoomMoved, destination token, media both ways afterwards, room membership); forward within and across cores (mirror with `FORWARDED`, media, active speaker, data both ways, RPC both ways and from the API, metadata following the source, removing and re-forwarding, the source leaving); permission and validation errors | pass; identical errors to upstream livekit-server, which answers `not implemented` to the calls themselves |
| `TestMixedCluster/move-from-*`: MoveParticipant to a room on another node (crabkit→livekit-server, crabkit→crabkit in all three forwarding modes) | pass |
| `TestMixedCluster/forward-from-*` (`e2e/run-cluster.sh direct\|psrpc\|fallback`): ForwardParticipant into a room on the other crabkit node over a forward link, both ways. Covers audio and three-layer simulcast VP8 (keyframes, switching the viewer to the low layer, the destination's layer needs reaching the source), active speaker, data and RPC in both directions, API PerformRpc to the mirror, metadata, removing and re-forwarding, the source leaving; an unreachable node gives a clear error | pass |
| Workspace unit tests | pass |
</details>

### Known differences from livekit-server

- **`MoveParticipant` / `ForwardParticipant` work.** Open-source
  livekit-server answers `not implemented` for both; LiveKit Cloud has them.
- **After a WHIP ICE restart, media resumes.** In livekit-server it doesn't.
- **TURN is not an open relay.** It only relays to this node's media sockets
  (see [Networking](#networking)).
- **`NodeStats` "system" packet counts** come from the media sockets, not from
  the network interface's queueing discipline, which livekit-server reads.
- **Media ports are per core** (see [Migrating](#migrating-from-livekit-server)).

## Architecture

```
  HTTP :7880 ──► Axum / Hyper       redis-rs       reqwest
                  └───────── Tokio control pool ─────┘
                                │
                  ┌─────────────┴─────────────┐
                  ▼                           ▼
             Media shard 0               Media shard 1
             Tokio LocalSet ◄─── mesh ──► Tokio LocalSet
             rooms, sessions              rooms, sessions
                  ▲                           ▲
                  │                           │
              UDP :7882                   UDP :7883
```

- **Shards.** Each media core runs a single-threaded Tokio runtime and a
  local task set. The shard at `hash(room) % shards` owns the room. Axum
  routes the upgrade request before the room accepts the WebSocket.
- **Multi-core fan-out.** A participant's subscriber connection and its
  downtracks form a `SubSession`. It stays on the room's shard until the room
  has more than `crabkit.fanout_threshold` (default 16) local subscribers.
  After that, new sessions go to the least-loaded shard. Each packet crosses
  to each other shard once, as an `Arc`, and every shard encrypts and sends to
  its own subscribers in parallel.
- **UDP.** Each shard owns a UDP port, so ICE candidates steer media straight
  to the owning core. Tokio receives datagrams. Crabkit batches sends with
  `sendmmsg`: a fan-out burst costs one syscall per 64 packets.
- **Zero-copy fan-out.** The payload is a shared `Arc<[u8]>`. Only the
  per-subscriber SRTP serialization copies it.
- **Control plane.** Two to four Tokio workers handle HTTP, Redis I/O and
  webhooks. Shard 0 owns agent state and the psrpc dispatcher. The other
  shards send it requests over the control queue.

### Crates

| Crate | Purpose |
|---|---|
| `crabkit-proto` | LiveKit protobufs (prost), generated by `cargo xtask proto` and checked in, so builds never run protoc |
| `crabkit-protojson` | protojson in both LiveKit dialects (prost-reflect + sonic-rs) |
| `crabkit-auth` | access tokens and grants (aws-lc-rs, sonic-rs) |
| `crabkit-config` | `livekit.yaml` schema and defaults (serde-saphyr) |
| `crabkit-rt` | thread-per-core runtime and cross-shard mesh (Tokio, crossfire) |
| `crabkit-http` | HTTP/1.1 server and WebSocket upgrade (Axum, Hyper, sockudo-ws) |
| `crabkit-sfu` | sans-IO media logic: codecs and keyframes, RTP munger, simulcast selector, audio levels |
| `crabkit-rtc` | shard engine: rooms, participants, str0m sessions, fan-out, dynacast, data |
| `crabkit-webhook` | webhook delivery (reqwest) |
| `crabkit-redis` | redis-rs integration for TLS, Cluster, Sentinel and pub/sub |
| `crabkit-psrpc` | LiveKit psrpc over Redis pub/sub (requests, claims/affinity, queues, multi, streams) |
| `crabkit-io` | IOInfo service: egress/ingress/SIP state in Redis, webhooks, validation, SIP trunk matching and dispatch rules |
| `crabkit-turn` | embedded TURN server, sans-IO: STUN/TURN codec (RFC 5769 vectors), allocations, stateless credentials |
| `crabkit-service` | routing, `/rtc` sessions, Twirp, WHIP, shard wiring, forward links, livekit-server node services and signal relay |
| `crabkit-server` | the `crabkit` binary (CLI compatible with livekit-server) |

## Development

```sh
cargo test --workspace
cargo xtask proto     # regenerate crates/proto from crates/proto/protos
```

End-to-end suites (Go and Python; the egress, ingress and SIP suites run
LiveKit's worker images with podman and need Redis on 6379):

```sh
e2e/run.sh                                  # RoomService, webhooks, RPC, permissions, connection quality, WHIP, move/forward
e2e/run-valkey-mtls.sh                      # OpenSSL and a TLS-enabled valkey-server on PATH
e2e/run-cluster.sh [direct|psrpc|fallback]  # two crabkit nodes over Redis
e2e/run-mixed.sh                            # a crabkit node and a livekit-server node in one cluster
e2e/run-shutdown.sh                         # graceful drain / SERVER_SHUTDOWN
e2e/run-turn.sh                             # embedded TURN (relay-only clients, TURN over TLS)
e2e/run-forcetls.sh                         # ForceTLS ICE fallback
e2e/run-egress.sh                           # LiveKit's egress worker; pass `livekit` to run against upstream
e2e/run-ingress.sh                          # LiveKit's ingress worker: RTMP, WHIP, URL pull
e2e/run-sip.sh                              # LiveKit's SIP service, calls looped back through it
e2e/python/run.sh                           # libwebrtc (LiveKit Python SDK) over UDP and ICE-TCP
e2e/python/run-agents.sh                    # LiveKit Agents workers
e2e/python/run-agents-cluster.sh            # agents on another node (psrpc dispatch)
```

LiveKit's own SDK integration suite, against a running `crabkit --dev`:

```sh
cd server-sdk-go && LIVEKIT_KEYS="devkey: secret" go test -run 'TestJoin|TestPubSub|TestResume|TestDataTrack' .
```

`demo/` has a small browser demo, a bot and a dev-only token endpoint (keys
`devkey` / `secret`).

## Part of the Sockudo family

crabkit is one of the [Sockudo](https://github.com/sockudo) projects:
protocol-compatible realtime servers in Rust.

| Project | What it is |
|---|---|
| [**Sockudo**](https://github.com/sockudo/sockudo) | Pusher-compatible realtime messaging server |
| [**sockudo-ws**](https://github.com/sockudo/sockudo-ws) | Low-latency WebSocket library; crabkit's WebSocket layer |
| **crabkit** | LiveKit-compatible WebRTC SFU |

crabkit is an independent project. It is not affiliated with or endorsed by
LiveKit, Inc. "LiveKit" is used only to describe protocol compatibility.

## License

[Apache-2.0](LICENSE). The protobufs in `crates/proto/protos` come from
[livekit/protocol](https://github.com/livekit/protocol) (Apache-2.0).
