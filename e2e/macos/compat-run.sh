#!/usr/bin/env bash
# LiveKit compatibility suite against the locally built crabkit:
# runs 'e2e/run.sh crabkit -v' and passes only if no test FAILs and the set of
# skipped tests equals the committed env-gated list (env-gated-tests.txt).
#   e2e/macos/compat-run.sh
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
e2e="$(cd "$here/.." && pwd)"
log="$here/compat-run.log"
expected_file="$here/env-gated-tests.txt"

"$e2e/run.sh" crabkit -v 2>&1 | tee "$log"
rc=${PIPESTATUS[0]}

status=0
fails="$(grep -E -- '--- FAIL' "$log" || true)"
if [ -n "$fails" ]; then
  echo "compat-run: FAIL lines:"
  printf '%s\n' "$fails"
  status=1
fi
if [ "$rc" -ne 0 ]; then
  echo "compat-run: e2e/run.sh exited $rc"
  status=1
fi
if ! grep -qE -- '--- PASS' "$log"; then
  echo "compat-run: no test passed"
  status=1
fi

scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT
grep -oE -- '--- SKIP: [^ ]+' "$log" | awk '{print $3}' | sort -u > "$scratch/skipped"
sed -e 's/#.*//' -e 's/[[:space:]]//g' "$expected_file" | grep -v '^$' | sort -u > "$scratch/expected"
if ! diff -u "$scratch/expected" "$scratch/skipped" > "$scratch/diff"; then
  echo "compat-run: SKIP set differs from $expected_file (- expected, + skipped):"
  cat "$scratch/diff"
  status=1
fi
echo "compat-run: skipped $(wc -l < "$scratch/skipped" | tr -d ' ') tests, expected $(wc -l < "$scratch/expected" | tr -d ' ')"
if [ "$status" -eq 0 ]; then
  echo "compat-run: PASS"
else
  echo "compat-run: FAIL"
fi
exit "$status"
