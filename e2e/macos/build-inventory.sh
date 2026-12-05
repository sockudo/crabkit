#!/usr/bin/env bash
# Inventory check for the Rust tests on this platform: the number of tests
# cargo lists must be at least the number of test attributes in crates/
# minus the Linux-only tests in linux-only-tests.txt (each with a reason).
#   e2e/macos/build-inventory.sh                  whole workspace
#   e2e/macos/build-inventory.sh --package NAME   one package (crates/<dir>)
# Exit 0 when listed >= expected, 1 otherwise or on errors, 2 on bad usage.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
list_file="$here/linux-only-tests.txt"
attr_re='^[[:space:]]*#\[(test|tokio::test|compio::test)(\(.*\))?\]'

pkg=""
while [ $# -gt 0 ]; do
  case "$1" in
    --package|-p) pkg="${2:?--package needs a name}"; shift 2 ;;
    -h|--help) sed -n '2,7p' "$0"; exit 0 ;;
    *) echo "build-inventory: unknown argument $1" >&2; exit 2 ;;
  esac
done

cd "$root"
scope="crates"
cargo_scope=(--workspace)
if [ -n "$pkg" ]; then
  scope=""
  for manifest in crates/*/Cargo.toml; do
    if grep -qE "^name[[:space:]]*=[[:space:]]*\"$pkg\"" "$manifest"; then
      scope="$(dirname "$manifest")"
      break
    fi
  done
  if [ -z "$scope" ]; then
    echo "build-inventory: no package $pkg under crates/" >&2
    exit 1
  fi
  cargo_scope=(--package "$pkg")
fi

# static inventory: test attributes in the scope
attrs="$( (grep -rhE "$attr_re" "$scope" --include='*.rs' || true) | wc -l | tr -d ' ')"

# Linux-only entries in the scope; each must have a reason and still exist
linux_only=0
bad=0
while IFS= read -r line || [ -n "$line" ]; do
  line="${line%%#*}"
  [ -z "${line//[[:space:]]/}" ] && continue
  entry="${line%%$'\t'*}"
  reason=""
  [ "$entry" != "$line" ] && reason="${line#*$'\t'}"
  path="${entry%::*}"
  name="${entry##*::}"
  if [ -z "${reason//[[:space:]]/}" ] || [ "$path" = "$entry" ]; then
    echo "build-inventory: malformed entry (want path::name<TAB>reason): $line" >&2
    bad=1
    continue
  fi
  if ! grep -qE "fn[[:space:]]+$name[[:space:]]*\(" "$path" 2>/dev/null; then
    echo "build-inventory: stale entry, $path defines no fn $name" >&2
    bad=1
    continue
  fi
  case "$path" in
    "$scope"/*) linux_only=$((linux_only + 1)) ;;
  esac
done < "$list_file"
[ "$bad" -ne 0 ] && exit 1

expected=$((attrs - linux_only))

# what cargo lists on this platform (doctests excluded: they have no attribute)
err="$(mktemp)"
trap 'rm -f "$err"' EXIT
if ! listing="$(RUSTFLAGS="-D warnings" cargo test "${cargo_scope[@]}" --locked -- --list 2>"$err")"; then
  tail -n 40 "$err" >&2
  echo "build-inventory: cargo test --list failed" >&2
  exit 1
fi
listed="$(printf '%s\n' "$listing" | grep -E ': test$' | grep -cvE '\(line [0-9]+\): test$' || true)"

echo "build-inventory: scope=$scope test attributes=$attrs linux-only=$linux_only expected=$expected listed=$listed"
if [ "$listed" -lt "$expected" ]; then
  echo "build-inventory: FAIL - $((expected - listed)) fewer tests listed than expected"
  exit 1
fi
echo "build-inventory: PASS"
