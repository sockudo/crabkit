# Media and signaling performance on Linux

This compares the Compio server at [b75b7f7](https://github.com/sockudo/crabkit/commit/b75b7f75fc0e9545e86650e63beb3f358ce9f959)
with the Tokio server at [6c189bf](https://github.com/sockudo/crabkit/commit/6c189bf5115d67fccb2f9265889febb452c6da48).
Both were built in release mode with the default allocator and Rust 1.100.1.
The Go 1.27.5 client used the same LiveKit SDK and probe for both servers.

## Forwarding

Each row reports the median of six runs. The range shows the smallest and
largest p99 across those runs. Latencies are milliseconds. CPU is process
CPU time in seconds, and RSS is the high-water mark in MiB. The [individual
measurements](tokio.csv) include sample counts, loss and elapsed time.

| Subscribers | Runtime | p50 | p99 | p99 range | CPU | Peak RSS |
|---:|:---|---:|---:|:---|---:|---:|
| 20 | Compio | 1.32 | 3.20 | 3.00–3.45 | 1.02 | 77.2 |
| 20 | Tokio | 1.32 | 3.08 | 2.99–3.59 | 1.00 | 82.1 |
| 100 | Compio | 1.91 | 5.70 | 5.30–6.09 | 2.62 | 142.5 |
| 100 | Tokio | 1.84 | 5.25 | 4.49–5.57 | 2.48 | 145.1 |
| 250 | Compio | 3.67 | 6.91 | 6.55–7.20 | 5.46 | 269.45 |
| 250 | Tokio | 3.71 | 6.91 | 6.61–7.56 | 5.33 | 272.15 |

Each runtime delivered all 4,262,400 expected packets. At 250 subscribers
the median p99 rounded to 6.91 ms for both builds. Tokio used 0.13 fewer
CPU seconds and 2.7 MiB more peak RSS at that size. The ranges overlap at
all three sizes. A preliminary run with randomized room placement reached
20.66 ms p99 on Tokio at 250 subscribers. The paired runs did not reproduce
that spike.

## Signaling

The [join probe](joins.csv) connected 100 participants sequentially in a
single room. Tokio had a higher p50 in all six pairs. The median of those
p50 values rose from 11.87 to 12.40 ms. Median elapsed time for the whole
probe, including disconnects, rose from 1.2 to 1.8 seconds. The median of
the per-run maximum join times rose from 31.87 to 57.61 ms. This regression
needs investigation before rollout.

## Method

The Linux arm64 VM had eight virtual CPUs. The server ran three media shards
on CPUs 0–2. The control workers shared that same CPU budget. The client
used CPUs 3–7. Both sides used loopback. Redis and webhooks were disabled
for this test, so these numbers do not measure TLS or cluster throughput.

One publisher sent 30 frames per second with eight 1,200-byte RTP packets
per frame. The probe waited for all subscriptions, warmed up for two seconds
and measured for eight seconds. Each subscriber counted each marked packet
once, including packets arriving during a 500 ms drain. The previous probe
used independent send and receive time windows, which could count packets
from warmup and miss the last packets in flight.

The same room name puts both servers on the same owner shard. Runs 1–3 used
`lat-3`, `lat-1` and `lat-0`, which map to shards 0, 1 and 2. Runs 4–6
repeated those rooms with the server order reversed for each pair.
CPU time and elapsed time include joins, warmup and teardown. The short
samples on a shared VM describe this workload only. Run longer tests on
the target hardware before setting a production capacity limit.

## Reproduce

On Linux, use a host with at least eight available CPUs and install the
build prerequisites, Go, Bash, bc, curl, taskset and GNU coreutils.
The Compio binary requires permission to use io_uring. Start at the repository root
with the benchmark ports free. The instructions use the current probe
and build both servers from the measured revisions.

```bash
git worktree add --detach ../crabkit-compio b75b7f75fc0e9545e86650e63beb3f358ce9f959
(cd ../crabkit-compio && cargo build --locked --release -p crabkit-server)
git worktree add --detach ../crabkit-tokio 6c189bf5115d67fccb2f9265889febb452c6da48
(cd ../crabkit-tokio && cargo build --locked --release -p crabkit-server)
mkdir -p target/release bench/bin
cp ../crabkit-compio/target/release/crabkit target/release/crabkit-compio
cp ../crabkit-tokio/target/release/crabkit target/release/crabkit-tokio
(cd bench && go build -o bin/latency ./cmd/latency && go build -o bin/jointime ./cmd/jointime)
export SERVER_CPUS=0-2 CLIENT_CPUS=3-7
bench/compare.sh
rooms=(lat-3 lat-1 lat-0 lat-3 lat-1 lat-0)
for run in compio1 tokio1 tokio2 compio2 compio3 tokio3 tokio4 compio4 compio5 tokio5 tokio6 compio6; do
  i=${run: -1}
  bench/run.sh "crabkit-${run%?}" jointime -n 100 --room "${rooms[i-1]}"
done
```
