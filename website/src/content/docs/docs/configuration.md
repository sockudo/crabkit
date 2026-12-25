---
title: Configuration
description: How crabkit reads livekit-server's configuration, and the crabkit-only settings.
---

Start with your existing `livekit.yaml`. For deployments using Redis, check
the [TLS settings](#redis-transport) before starting a node.

## Sources and precedence

Configuration comes from, in increasing order of priority:

1. The config file: `--config <file>` (or `LIVEKIT_CONFIG_FILE`).
2. A config body: `--config-body <yaml>` (or `LIVEKIT_CONFIG`), typical in
   containers.
3. Flags and environment variables. Every scalar key is both:
   `--rtc.tcp_port 7881`, `LIVEKIT_ROOM_EMPTY_TIMEOUT=60`.

`crabkit help-verbose` lists every generated flag.

## YAML or TOML

YAML is the default. A file ending in `.toml` is read as TOML, and a config body
is detected from its content. Every key works the same in both:

```toml
port = 7880
prometheus_port = 6789

[redis]
cluster_addresses = ["redis-0:6379", "redis-1:6379", "redis-2:6379"]

[keys]
APIxxxxxxxx = "<secret of 32+ characters>"

[crabkit]
max_drain_time = "30m"
```

## Redis transport

Source builds support these settings for the server and `list-nodes`.

| Setting | Behaviour |
| --- | --- |
| `redis.tls.enabled` | Set to `true` to enable TLS and read the certificate settings below. Defaults to `false`. |
| `redis.tls.ca_cert_file` | PEM file with trusted CA certificates. Omit to use system roots. |
| `redis.tls.client_cert_file` and `redis.tls.client_key_file` | Supply both PEM paths for mutual TLS or omit both for server authentication only. |
| `redis.tls.server_name` | Override the expected certificate name for a standalone address. Leave unset for Sentinel and Cluster. |
| `redis.tls.insecure` | Rejected when `redis.tls.enabled` is true. |
| `redis.use_tls` | Legacy switch for TLS with system roots when `redis.tls.enabled` is false. |

If both switches are off, the connection is plaintext even if you supply
certificate paths. See [Redis and Valkey TLS](/docs/clustering/#redis-and-valkey-tls)
for a working configuration.

## crabkit settings

These live under `crabkit:` and are all optional. Defaults are shown.

```yaml
crabkit:
  # runtime
  threads: 0                   # shards; 0 = one per core
  pin_threads: true            # pin each shard to its core
  fanout_threshold: 16         # local subscribers per room before spreading across cores

  # clustering
  cluster_forwarding: direct   # or psrpc: reach other nodes only through Redis
  advertise_address: ""        # host:port other crabkit nodes forward to (default: bind/node IP + port)
  cluster_keyspace: livekit    # or native: crabkit-only layout that scales across Redis Cluster shards
  node_dead_after: 10s         # heartbeat age after which a node's rooms are reassigned
  node_cpu_limit: 0.9          # new rooms avoid nodes above this CPU load

  # lifecycle and limits
  max_drain_time: 0s           # SIGTERM drain limit before rooms close (0 = until empty)
  max_connections_per_shard: 0 # 0 = 90% of the fd limit, split across cores
  max_connections_per_ip: 0    # 0 = unlimited; mind carrier-grade NAT
  http_idle_timeout: 120s      # keep-alive connections
  http_request_timeout: 30s    # a request's head and body (slowloris guard)
```

| Key | What it does |
|---|---|
| `threads` | Number of shards. Set it to the cores you give the process, especially in containers. |
| `pin_threads` | Pins shard *n* to core *n*. Turn off only when sharing cores with other workloads. |
| `fanout_threshold` | When a room has more local subscribers than this, new subscriber sessions go to the least-loaded core. |
| `cluster_forwarding` | `direct`: forward to other crabkit nodes over their HTTP port, falling back to psrpc. `psrpc`: always go through Redis. |
| `advertise_address` | Where other crabkit nodes reach this one. Set it when the bind address isn't routable from peers. |
| `cluster_keyspace` | `livekit` (mixes with livekit-server) or `native` (crabkit-only, scales across Redis Cluster). See [Clustering](/docs/clustering/#redis-keyspaces). |
| `node_dead_after` | How stale a node's heartbeat may be before another node takes over its rooms. |
| `node_cpu_limit` | New rooms avoid nodes above this CPU load (0 to 1). |
| `max_drain_time` | After the first SIGTERM, how long to wait for calls to end before closing rooms. |
| `max_connections_per_shard` | TCP connection cap per core. |
| `max_connections_per_ip` | TCP connection cap per client IP. |
| `http_idle_timeout`, `http_request_timeout` | Hyper limits the header wait to the shorter of the idle and request timeouts. Body reads have a separate request timeout. |

## LiveKit keys that matter most

```yaml
port: 7880
prometheus_port: 6789
rtc:
  udp_port: 7882             # base port: one per core from here
  tcp_port: 7881             # base ICE-TCP port: one per core from here
  use_external_ip: false     # set node_ip explicitly, or true behind 1:1 NAT
  congestion_control:
    allow_pause: false       # pause video a subscriber's bandwidth can't carry
redis:
  address: redis:6379        # or cluster_addresses / sentinel_*
keys:
  APIxxxxxxxx: <secret of 32+ characters>
logging:
  json: true
limit:
  num_tracks: 0              # tracks in+out per node before joins get 503 (0 = off)
  bytes_per_sec: 0           # media bytes/s per node before joins get 503 (0 = off)
turn:
  enabled: false
```

:::danger
Never run `--dev` or `development: true` in production. Both install the public
`devkey` / `secret` pair.
:::
