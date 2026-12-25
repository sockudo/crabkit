---
title: Benchmarks
description: Paired results for Tokio and Compio, plus the 0.1.0 comparison with livekit-server.
---

## Tokio and Compio

The runtime comparison used six paired runs on one Linux arm64 VM. The
server shared three virtual CPUs between media and control work. Clients
ran on five other CPUs over loopback. Each pair used the same room and
owner shard. We reversed the order for the second half of the runs.

| Metric | Compio | Tokio |
| --- | ---: | ---: |
| Media latency p50, 250 subscribers | 3.67 ms | 3.71 ms |
| Media latency p99, 250 subscribers | 6.91 ms | 6.91 ms |
| Server CPU time, 250 subscribers | 5.46 s | 5.33 s |
| Peak memory, 250 subscribers | 269.45 MiB | 272.15 MiB |
| Sequential join p50 | 11.87 ms | 12.40 ms |

Each value is the median of six runs. Both servers delivered all expected
packets across the 20, 100 and 250 subscriber tests. In a separate test of
100 sequential joins per run, the Go SDK took longer to connect on Tokio
in all six pairs. Redis and webhooks were disabled.

See the [method and reproduction steps](https://github.com/sockudo/crabkit/blob/main/bench/tokio.md)
and the raw [media](https://github.com/sockudo/crabkit/blob/main/bench/tokio.csv)
and [join](https://github.com/sockudo/crabkit/blob/main/bench/joins.csv) results.

## Version 0.1.0 and livekit-server

This earlier comparison used different hardware and a different probe.
Compare the two servers within each experiment only.

One publisher sends VP8-framed RTP at 240 packets/s × 1200 bytes to N subscribers
in a single room.

| Subscribers | Latency p50 / p99, crabkit | Latency p50 / p99, livekit-server | CPU seconds, crabkit / livekit-server | Peak RSS, crabkit / livekit-server |
|---:|---|---|---|---|
| 20 | **0.58 / 1.26 ms** | 0.66 / 1.29 ms | **0.88** / 1.15 | – |
| 100 | **0.98 / 1.94 ms** | 2.59 / 5.22 ms | **3.55** / 4.32 | – |
| 250 | **2.30 / 4.6 ms** | 6.49 / 13.5 ms | **9.0** / 10.4 | **308** / 655 MB |

What this shows:

- **Latency.** At 20 subscribers the two are close. At 100, crabkit's median is
  2.6× lower; at 250, 2.8× lower, with a p99 of 4.6 ms against 13.5 ms. The gap
  grows with room size because crabkit spreads a large room's subscribers across
  cores and sends to them in parallel.
- **CPU.** 13% to 23% fewer CPU seconds for the same work.
- **Memory.** At 250 subscribers, 308 MB peak RSS against 655 MB.

### Join time

Sequential join latency (`bench/cmd/jointime`) is **12.6 ms** for crabkit and
**11.6 ms** for livekit-server: on par, with livekit-server slightly ahead.

## Method

- **Latency** is the one-way time from the publisher's write to the subscriber's
  read, measured on the same clock (both clients run on the same host).
- **Hardware:** one AMD Ryzen 9 7950X (16 cores, 32 threads).
- **Isolation:** the server is pinned to 4 hardware threads and the clients (Go
  SDK, pion) to the other 28, so client load doesn't compete with the server.
- **CPU seconds** and **peak RSS** are the server process's, as reported by
  `bench/run.sh`.
- crabkit used its default allocator, mimalloc.

### Allocators

At 250 subscribers, mimalloc v3 and jemalloc were within noise of each other, and
snmalloc used about 9% more CPU. mimalloc is the default; switch with
`--no-default-features --features jemalloc` (or `snmalloc`).

## Reproduce

Start in a clone of the repository. Use a separate worktree for the
release so the server and client probe match the original experiment.

```sh
git worktree add --detach ../crabkit-v0.1.0 v0.1.0
cd ../crabkit-v0.1.0
cargo build --release -p crabkit-server
cp target/release/crabkit target/release/crabkit-mimalloc
cd bench && go build -o bin/latency ./cmd/latency
./run.sh crabkit-mimalloc latency --subscribers 250
./run.sh livekit latency --subscribers 250   # needs livekit-server on PATH
```

`bench/run.sh` pins the server to `SERVER_CPUS` (default `0-3`) and the clients
to `CLIENT_CPUS` (default `4-31`). It prints the server's CPU seconds, average
CPU and peak RSS. Adjust both ranges to your machine's core count.

## Caveats

- One machine, loopback networking: this measures the server's own cost, not
  network effects.
- One publisher per room. Rooms with many publishers, simulcast switching under
  loss, and audio-only rooms behave differently; measure your own traffic mix
  before sizing a fleet (see [Running in production](/docs/production/#scaling-model)).
