#!/usr/bin/env bash
# Negative control for e2e/macos/compat-run.sh: a server whose devkey secret
# differs from the suite's must make TestRoomServiceAndWebhooks fail with an
# authentication error. Passes (exit 0) only when that failure is observed.
#   e2e/macos/neg-compat.sh
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
e2e="$(cd "$here/.." && pwd)"
bin="$e2e/../target/${PROFILE:-debug}/crabkit"
out="$here/neg-compat.log"
# e2e/run.sh's config, with a secret the suite does not know
cfg='keys:
  devkey: wrong-secret
webhook:
  api_key: devkey
  urls: ["http://127.0.0.1:18080"]'
if [ ! -x "$bin" ]; then
  echo "neg-compat: $bin not built" >&2
  exit 1
fi
LIVEKIT_CONFIG="$cfg" "$bin" --dev > "$e2e/server.log" 2>&1 &
pid=$!
trap 'kill $pid 2>/dev/null || true; wait $pid 2>/dev/null || true' EXIT
up=0
for _ in $(seq 1 50); do curl -s localhost:7880/ >/dev/null && { up=1; break; }; sleep 0.1; done
if [ "$up" != 1 ]; then
  echo "neg-compat: server did not start (see $e2e/server.log)" >&2
  exit 1
fi
(cd "$e2e" && go test -count=1 -run TestRoomServiceAndWebhooks -v ./...) > "$out" 2>&1
rc=$?
cat "$out"
echo "neg-compat: go test exit code $rc"
if ! grep -q -- '--- FAIL: TestRoomServiceAndWebhooks' "$out"; then
  echo "neg-compat: FAIL - no '--- FAIL: TestRoomServiceAndWebhooks' line with a wrong devkey secret"
  exit 1
fi
auth_re='(^|[^0-9.])401([^0-9]|$)|unauthenticated|permission'
if ! grep -qiE "$auth_re" "$out"; then
  echo "neg-compat: FAIL - TestRoomServiceAndWebhooks failed without an authentication error"
  exit 1
fi
echo "neg-compat: PASS - wrong secret rejected: $(grep -m1 -iE "$auth_re" "$out" | sed 's/^[[:space:]]*//')"
exit 0
