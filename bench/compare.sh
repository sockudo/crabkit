#!/usr/bin/env bash
# Compare two release binaries using the same latency probe on disjoint CPUs.
# See bench/tokio.md for build instructions.
set -euo pipefail
cd "$(dirname "$0")/.."
export SERVER_CPUS=${SERVER_CPUS:-0-2}
export CLIENT_CPUS=${CLIENT_CPUS:-3-7}
out=${RESULTS_DIR:-$(mktemp -d)}
mkdir -p "$out"
echo "Client logs: $out" >&2
if (( $# == 0 )); then set -- 20 100 250; fi
for n in "$@"; do
  for run in compio1 tokio1 tokio2 compio2 compio3 tokio3; do
    echo "$n $run"
    log="$out/$run-$n.log"
    if ! timeout 90 bash bench/run.sh "crabkit-${run%?}" latency --subscribers "$n" \
      --duration 8s --warmup 2s >"$log" 2>&1; then
      tail -10 "$log" >&2
      exit 1
    fi
    tail -3 "$log"
  done
done
