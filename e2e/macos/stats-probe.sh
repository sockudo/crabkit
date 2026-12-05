#!/usr/bin/env bash
# Process and node stats probe: crabkit's /metrics must report the same
# memory, CPU time and open file descriptors as ps and lsof for its PID, and
# its cluster node record (Redis "nodes") the same 1-minute load average as
# sysctl vm.loadavg.
#   e2e/macos/stats-probe.sh                    full check (needs redis-server)
#   e2e/macos/stats-probe.sh --compare-pid PID  compare /metrics against
#                                               another process (negative control)
# Tolerances: memory 10 %, open fds 5, CPU 1 s, load average 0.5.
# Exit codes: 0 all match, 3 MISMATCH, 4 BLOCKED (redis-server not on PATH),
# 1 setup error, 2 bad usage.
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
bin="$root/target/${PROFILE:-debug}/crabkit"
prom_port=6789
redis_port="${STATS_REDIS_PORT:-16379}"

compare_pid=""
while [ $# -gt 0 ]; do
  case "$1" in
    --compare-pid) compare_pid="${2:-}"; [ -n "$compare_pid" ] || { echo "--compare-pid needs a PID" >&2; exit 2; }; shift 2 ;;
    -h|--help) sed -n '2,12p' "$0"; exit 0 ;;
    *) echo "stats-probe: unknown argument $1" >&2; exit 2 ;;
  esac
done

scratch="$(mktemp -d "${TMPDIR:-/tmp}/crabkit-stats.XXXXXX")"
server_pid=""
redis_pid=""
cleanup() {
  [ -n "$server_pid" ] && { kill "$server_pid" 2>/dev/null; wait "$server_pid" 2>/dev/null; }
  [ -n "$redis_pid" ] && { kill "$redis_pid" 2>/dev/null; wait "$redis_pid" 2>/dev/null; }
  rm -rf "$scratch"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

if [ ! -x "$bin" ]; then
  echo "stats-probe: $bin not built" >&2
  exit 1
fi

# cluster mode against a scratch redis-server (full check only)
have_redis=0
if [ -z "$compare_pid" ] && command -v redis-server >/dev/null 2>&1; then
  have_redis=1
  redis-server --port "$redis_port" --bind 127.0.0.1 --save '' --appendonly no > "$scratch/redis.log" 2>&1 &
  redis_pid=$!
  up=0
  for _ in $(seq 1 50); do (exec 3<>"/dev/tcp/127.0.0.1/$redis_port") 2>/dev/null && { up=1; break; }; sleep 0.1; done
  if [ "$up" != 1 ]; then
    echo "stats-probe: redis-server did not start on port $redis_port" >&2
    cat "$scratch/redis.log" >&2
    exit 1
  fi
fi

cfg="$scratch/crabkit.yaml"
{
  echo "prometheus_port: $prom_port"
  if [ "$have_redis" = 1 ]; then echo "redis: {address: \"127.0.0.1:$redis_port\"}"; fi
} > "$cfg"
env -u LIVEKIT_CONFIG "$bin" --dev --config "$cfg" > "$scratch/server.log" 2>&1 &
server_pid=$!
up=0
for _ in $(seq 1 100); do curl -sf "http://127.0.0.1:$prom_port/metrics" >/dev/null && { up=1; break; }; sleep 0.1; done
if [ "$up" != 1 ]; then
  echo "stats-probe: no /metrics on port $prom_port" >&2
  cat "$scratch/server.log" >&2
  exit 1
fi
sleep 2   # past startup

target="${compare_pid:-$server_pid}"
if ! kill -0 "$target" 2>/dev/null; then
  echo "stats-probe: PID $target is not running" >&2
  exit 1
fi

# one moment: scrape, then the OS tools
metrics="$(curl -sf "http://127.0.0.1:$prom_port/metrics")" || { echo "stats-probe: scrape failed" >&2; exit 1; }
ps_line="$(ps -o rss=,time= -p "$target")"
lsof_out="$(lsof -nP -p "$target" 2>/dev/null)"

metric() { printf '%s\n' "$metrics" | awk -v n="$1" 'index($1, n "{") == 1 || $1 == n { print $2; exit }'; }
m_rss="$(metric process_resident_memory_bytes)"
m_cpu="$(metric process_cpu_seconds_total)"
m_fds="$(metric process_open_fds)"
ps_rss_kb="$(printf '%s\n' "$ps_line" | awk '{print $1}')"
ps_time="$(printf '%s\n' "$ps_line" | awk '{print $2}')"
# [[dd-]hh:]mm:ss.ss -> seconds
ps_cpu="$(printf '%s\n' "$ps_time" | awk '{ d = 0; t = $1; if (index(t, "-")) { split(t, a, "-"); d = a[1]; t = a[2] }
  n = split(t, p, ":"); s = 0; for (i = 1; i <= n; i++) s = s * 60 + p[i]; print s + d * 86400 }')"
ps_rss=$((ps_rss_kb * 1024))
# lines whose FD column is a descriptor number (cwd, txt and mapped files are not fds)
lsof_fds="$(printf '%s\n' "$lsof_out" | awk 'NR > 1 && $4 ~ /^[0-9]+/' | wc -l | tr -d ' ')"
lsof_lines="$(printf '%s\n' "$lsof_out" | grep -c . || true)"

mismatch=0
check() { # name metric os tolerance-kind tolerance
  local name="$1" m="$2" os="$3" kind="$4" tol="$5" verdict rel=""
  if [ -z "$m" ]; then
    verdict="MISSING"
  else
    verdict="$(awk -v m="$m" -v o="$os" -v k="$kind" -v t="$tol" 'BEGIN {
      d = m - o; if (d < 0) d = -d
      lim = (k == "rel") ? o * t : t
      print (m > 0 && d <= lim) ? "ok" : "MISMATCH" }')"
  fi
  [ "$kind" = rel ] && rel=" (relative)"
  printf '%-32s metric=%-16s os=%-16s tolerance=%s%s  %s\n' "$name" "${m:-<none>}" "$os" "$tol" "$rel" "$verdict"
  [ "$verdict" = ok ] || mismatch=1
}

echo "stats-probe: crabkit pid=$server_pid, OS values from pid=$target"
echo "ps -o rss=,time= -p $target: $ps_line"
echo "lsof -p $target: $lsof_lines lines, $lsof_fds numeric fds"
check process_resident_memory_bytes "$m_rss" "$ps_rss" rel 0.10
check process_cpu_seconds_total "$m_cpu" "$ps_cpu" abs 1
check process_open_fds "$m_fds" "$lsof_fds" abs 5

if [ -n "$compare_pid" ]; then
  if [ "$mismatch" = 1 ]; then
    echo "MISMATCH: /metrics of crabkit (pid $server_pid) does not match ps/lsof of pid $target"
    exit 3
  fi
  echo "stats-probe: /metrics match pid $target"
  exit 0
fi

node_status=ok
if [ "$have_redis" != 1 ]; then
  node_status=blocked
else
  if ! command -v node >/dev/null 2>&1; then
    echo "stats-probe: node (Node.js) is needed to decode the node record" >&2
    exit 1
  fi
  # HGETALL nodes over RESP; print "<node id> <stats(4).load_avg_last1min(18, float)>"
  read_load='
const net = require("node:net");
const port = Number(process.argv[1]);
const s = net.connect(port, "127.0.0.1", () => s.write("*2\r\n$7\r\nHGETALL\r\n$5\r\nnodes\r\n"));
let buf = Buffer.alloc(0);
const line = (at) => { const e = buf.indexOf("\r\n", at); return e < 0 ? null : [buf.toString("latin1", at, e), e + 2]; };
function parse() {
  let r = line(0); if (!r) return null;
  if (r[0][0] !== "*") throw new Error("unexpected reply " + r[0]);
  const n = Number(r[0].slice(1)); let at = r[1]; const items = [];
  for (let i = 0; i < n; i++) {
    r = line(at); if (!r) return null;
    const len = Number(r[0].slice(1)); at = r[1];
    if (buf.length < at + len + 2) return null;
    items.push(buf.subarray(at, at + len)); at += len + 2;
  }
  return items;
}
function varint(b, p) { let v = 0, m = 1; for (;;) { const x = b[p.i++]; v += (x & 0x7f) * m; if (x < 0x80) return v; m *= 128; } }
function fields(b) {
  const out = []; const p = { i: 0 };
  while (p.i < b.length) {
    const tag = varint(b, p), f = Math.floor(tag / 8), wt = tag % 8;
    if (wt === 0) out.push([f, varint(b, p)]);
    else if (wt === 1) { out.push([f, b.subarray(p.i, p.i + 8)]); p.i += 8; }
    else if (wt === 2) { const l = varint(b, p); out.push([f, b.subarray(p.i, p.i + l)]); p.i += l; }
    else if (wt === 5) { out.push([f, b.subarray(p.i, p.i + 4)]); p.i += 4; }
    else throw new Error("wire type " + wt);
  }
  return out;
}
s.on("data", (d) => {
  buf = Buffer.concat([buf, d]);
  const items = parse(); if (!items) return;
  s.end();
  for (let i = 0; i + 1 < items.length; i += 2) {
    const stats = fields(items[i + 1]).find(([f]) => f === 4);
    const load = stats ? fields(stats[1]).find(([f]) => f === 18) : null;
    console.log(items[i].toString() + " " + (load ? load[1].readFloatLE(0) : 0));
  }
});
s.on("error", (e) => { console.error(e.message); process.exit(1); });
'
  node_line=""
  for _ in $(seq 1 40); do
    node_line="$(node -e "$read_load" "$redis_port" | head -1)"
    [ -n "$node_line" ] && break
    sleep 0.5
  done
  vm_loadavg="$(sysctl -n vm.loadavg)"
  if [ -z "$node_line" ]; then
    echo "stats-probe: no node record in Redis \"nodes\" after 20 s"
    mismatch=1
  else
    node_id="${node_line%% *}"
    node_load="${node_line##* }"
    sys_load="$(printf '%s\n' "$vm_loadavg" | tr -d '{}' | awk '{print $1}')"
    echo "node $node_id: sysctl -n vm.loadavg: $vm_loadavg"
    check "NodeStats.load_avg_last1min" "$node_load" "$sys_load" abs 0.5
  fi
fi

if [ "$mismatch" = 1 ]; then
  echo "MISMATCH: crabkit stats differ from the OS tools beyond tolerance"
  exit 3
fi
if [ "$node_status" = blocked ]; then
  echo "BLOCKED: redis-server not on PATH; node load (NodeStats.load_avg_last1min vs sysctl vm.loadavg) not checked"
  exit 4
fi
echo "stats-probe: all stats match"
exit 0
