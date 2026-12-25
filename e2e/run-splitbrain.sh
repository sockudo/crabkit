#!/usr/bin/env bash
# Split brain: node A reaches Redis through a proxy the test cuts and
# restores; node B uses Redis directly. Runs TestSplitBrainHeals.
#   KEYSPACE=native e2e/run-splitbrain.sh [go test args...]
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
bin="$here/../target/${PROFILE:-debug}/crabkit"
redis-cli ping >/dev/null
redis-cli del room_node_map rooms nodes crabkit_node_addrs >/dev/null
redis-cli --scan --pattern 'ck:*' | xargs -r redis-cli del >/dev/null
redis-cli --scan --pattern 'room_participants:*' | xargs -r redis-cli del >/dev/null
proxy_port=6391
start_proxy() { socat TCP-LISTEN:$proxy_port,fork,reuseaddr TCP:127.0.0.1:6379 & }
# [N]: the pattern must not match the shell running pkill (dash, as /bin/sh
# on Ubuntu, does not exec its last command, so pkill would kill its parent)
kill_proxy="pkill -f 'TCP-LISTE[N]:$proxy_port'"
stop_proxy() { sh -c "$kill_proxy" || true; }
stop_proxy
start_proxy
ks=""; [ "${KEYSPACE:-}" = native ] && ks="cluster_keyspace: native, "
common="node_stats: {stats_update_interval: 1s}"
LIVEKIT_CONFIG="redis: {address: \"127.0.0.1:$proxy_port\"}
$common
crabkit: {${ks}node_dead_after: 3s}" "$bin" --dev --threads 2 --port 7880 --udp-port 7882 > "$here/node-a.log" 2>&1 &
a=$!
LIVEKIT_CONFIG="redis: {address: \"127.0.0.1:6379\"}
$common
rtc: {tcp_port: 7895}
crabkit: {${ks}node_dead_after: 3s}" "$bin" --dev --threads 2 --port 7890 --udp-port 7900 > "$here/node-b.log" 2>&1 &
b=$!
trap 'kill $a $b 2>/dev/null || true; wait $a $b 2>/dev/null || true; stop_proxy' EXIT
for p in 7880 7890; do for _ in $(seq 1 50); do curl -s localhost:$p/ >/dev/null && break; sleep 0.1; done; done
sleep 2   # first heartbeats
node() { sed 's/\x1b\[[0-9;]*m//g' "$1" | grep -o 'node=ND_[A-Za-z0-9]*' | head -1 | cut -d= -f2; }
node_a=$(node "$here/node-a.log")
node_b=$(node "$here/node-b.log")
if [[ -z "$node_a" || -z "$node_b" || "$node_a" == "$node_b" ]]; then
  echo "Expected distinct cluster node IDs, got '$node_a' and '$node_b'" >&2
  exit 1
fi
cd "$here" && SPLIT_URLS="ws://localhost:7880,ws://localhost:7890" SPLIT_NODE_A="$node_a" \
  SPLIT_DEAD_AFTER=3s SPLIT_CUT="$kill_proxy" \
  SPLIT_HEAL="setsid socat TCP-LISTEN:$proxy_port,fork,reuseaddr TCP:127.0.0.1:6379 >/dev/null 2>&1 < /dev/null &" \
  go test -count=1 -run 'TestSplitBrainHeals' -v ./... "$@"
