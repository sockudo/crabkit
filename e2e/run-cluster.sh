#!/usr/bin/env bash
# Two crabkit nodes sharing a local Redis.
#   e2e/run-cluster.sh [direct|psrpc|fallback] [go test args...]
# direct   (default) the nodes forward to each other's HTTP port
# psrpc    crabkit.cluster_forwarding: psrpc (only Redis between the nodes)
# fallback node A advertises a closed port, so B falls back to psrpc
# Runs TestClusterTwoNodes and TestMixedCluster.
# KEYSPACE=native uses crabkit's own Redis layout (crabkit.cluster_keyspace).
# REDIS_CLUSTER=host:port,... runs against a Redis Cluster instead of 127.0.0.1:6379.
# FAILOVER=host:port (with REDIS_CLUSTER) runs the tests, kills that Redis
# primary, waits for its replica to take over and runs them again on the
# same crabkit nodes.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
bin="$here/../target/${PROFILE:-debug}/crabkit"
mode="${1:-direct}"
shift || true
if [ -n "${REDIS_CLUSTER:-}" ]; then
  redis_cfg="redis: {cluster_addresses: [$(echo "$REDIS_CLUSTER" | sed 's/[^,]*/"&"/g')]}"
  for hp in ${REDIS_CLUSTER//,/ }; do redis-cli -h "${hp%:*}" -p "${hp#*:}" flushall >/dev/null; done
else
  redis_cfg='redis: {address: "127.0.0.1:6379"}'
  redis-cli ping >/dev/null
  redis-cli del room_node_map rooms nodes crabkit_node_addrs >/dev/null
  redis-cli --scan --pattern 'ck:*' | xargs -r redis-cli del >/dev/null
fi
ks=""; [ "${KEYSPACE:-}" = native ] && ks="cluster_keyspace: native, "
fwd=""; adv_a=""
case "$mode" in
  direct) ;;
  psrpc) fwd="cluster_forwarding: psrpc" ;;
  fallback) adv_a='advertise_address: "127.0.0.1:9"' ;;
  *) echo "unknown mode $mode" >&2; exit 2 ;;
esac
LIVEKIT_CONFIG="$redis_cfg
crabkit: {$ks$fwd${adv_a:+$adv_a}}" "$bin" --dev --threads 2 --port 7880 --udp-port 7882 > "$here/node-a.log" 2>&1 &
a=$!
LIVEKIT_CONFIG="$redis_cfg
rtc: {tcp_port: 7895}
crabkit: {$ks$fwd}" "$bin" --dev --threads 2 --port 7890 --udp-port 7900 > "$here/node-b.log" 2>&1 &
b=$!
trap 'kill $a $b 2>/dev/null || true; wait $a $b 2>/dev/null || true' EXIT
for p in 7880 7890; do for _ in $(seq 1 50); do curl -s localhost:$p/ >/dev/null && break; sleep 0.1; done; done
sleep 2.5   # first heartbeats
run='TestClusterTwoNodes|TestMixedCluster'
node() { sed 's/\x1b\[[0-9;]*m//g' "$1" | grep -o 'node=ND_[A-Za-z0-9]*' | head -1 | cut -d= -f2; }
node_a=$(node "$here/node-a.log")
node_b=$(node "$here/node-b.log")
if [[ -z "$node_a" || -z "$node_b" || "$node_a" == "$node_b" ]]; then
  echo "Expected distinct cluster node IDs, got '$node_a' and '$node_b'" >&2
  exit 1
fi
unreachable=""; [ "$mode" = fallback ] && unreachable=crabkit-a
tests() {
  (cd "$here" && MIXED_UNREACHABLE="$unreachable" CLUSTER_URLS="ws://localhost:7880,ws://localhost:7890" \
    MIXED_A="crabkit-a,ws://127.0.0.1:7880,$node_a" \
    MIXED_B="crabkit-b,ws://127.0.0.1:7890,$node_b" \
    go test -count=1 -run "$run" -v ./... "$@")
}
tests "$@"
if [ -n "${FAILOVER:-}" ]; then
  fh="${FAILOVER%:*}" fp="${FAILOVER#*:}"
  echo "--- failover: killing Redis primary $FAILOVER"
  redis-cli -h "$fh" -p "$fp" shutdown nosave >/dev/null 2>&1 || true
  other="${REDIS_CLUSTER%%,*}"; [ "$other" = "$FAILOVER" ] && other="$(echo "$REDIS_CLUSTER" | cut -d, -f2)"
  for _ in $(seq 1 100); do
    rc() { redis-cli -h "${other%:*}" -p "${other#*:}" "$@" | tr -d '\r'; }
    state="$(rc cluster info | grep cluster_state: | cut -d: -f2)"
    # the dead primary is marked failed and the cluster serves every slot again
    rc cluster nodes | grep ":$fp@" | grep -q fail && [ "$state" = ok ] && break
    sleep 0.2
  done
  echo "--- failover: cluster_state=$state"
  sleep 1
  tests "$@"
fi
