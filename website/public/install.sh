#!/bin/sh
# crabkit installer: https://crabkit.sockudo.io
#
#   curl -fsSL https://crabkit.sockudo.io/install.sh | sh
#
# Downloads a release from GitHub, verifies it against the release's
# SHA256SUMS and installs the `crabkit` binary.
#
# Environment:
#   CRABKIT_VERSION      release tag to install (default: the latest release), e.g. v0.1.0
#   CRABKIT_INSTALL_DIR  where to put the binary (default: /usr/local/bin, or
#                        ~/.local/bin when that isn't writable and sudo isn't available)
#   CRABKIT_LIBC         on Linux, musl (default: fully static) or gnu (glibc 2.28+)
#   CRABKIT_REPO         GitHub repository to download from (default: sockudo/crabkit)
#
# Platforms: Linux (x86_64, aarch64) and macOS on Apple Silicon (arm64, for
# development and testing). Intel Macs are not supported.
#
# Or pass flags: sh install.sh --version v0.1.0 --dir ~/bin --libc gnu
set -eu

REPO="${CRABKIT_REPO:-sockudo/crabkit}"
VERSION="${CRABKIT_VERSION:-}"
INSTALL_DIR="${CRABKIT_INSTALL_DIR:-}"
LIBC="${CRABKIT_LIBC:-musl}"

say() { printf '%s\n' "crabkit: $*"; }
warn() { printf '%s\n' "crabkit: warning: $*" >&2; }
die() {
	printf '%s\n' "crabkit: error: $*" >&2
	exit 1
}

while [ $# -gt 0 ]; do
	case "$1" in
	--version) VERSION="${2:?--version needs a tag}"; shift 2 ;;
	--dir) INSTALL_DIR="${2:?--dir needs a path}"; shift 2 ;;
	--libc) LIBC="${2:?--libc needs musl or gnu}"; shift 2 ;;
	-h | --help)
		sed -n '2,21p' "$0" 2>/dev/null | sed 's/^# \{0,1\}//'
		exit 0
		;;
	*) die "unknown option: $1 (try --help)" ;;
	esac
done

need() { command -v "$1" >/dev/null 2>&1 || die "$1 is required but was not found"; }

if command -v curl >/dev/null 2>&1; then
	fetch() { curl -fsSL --retry 3 -o "$2" "$1"; }
	fetch_url() { curl -fsSLI -o /dev/null -w '%{url_effective}' "$1"; }
elif command -v wget >/dev/null 2>&1; then
	fetch() { wget -q -O "$2" "$1"; }
	fetch_url() { wget -q -S --spider "$1" 2>&1 | sed -n 's/^ *[Ll]ocation: *//p' | tail -n1 | tr -d '\r'; }
else
	die "curl or wget is required"
fi
need tar
need uname

# platform
OS="$(uname -s)"
MACHINE="$(uname -m)"
case "$OS" in
Linux)
	case "$MACHINE" in
	x86_64 | amd64) ARCH=x86_64 ;;
	aarch64 | arm64) ARCH=aarch64 ;;
	*) die "unsupported architecture $MACHINE: releases cover x86_64 and aarch64" ;;
	esac

	case "$LIBC" in
	musl | gnu) ;;
	*) die "CRABKIT_LIBC must be musl or gnu, not $LIBC" ;;
	esac

	# x86_64 builds target x86-64-v3 (AVX2, BMI2, FMA, MOVBE)
	if [ "$ARCH" = x86_64 ] && [ -r /proc/cpuinfo ]; then
		flags="$(grep -m1 '^flags' /proc/cpuinfo || true)"
		for f in avx2 bmi2 fma movbe; do
			case " $flags " in
			*" $f "*) ;;
			*) die "this CPU lacks $f: x86_64 builds need x86-64-v3 (Intel Haswell / AMD Excavator or newer). Build from source with a lower target-cpu instead." ;;
			esac
		done
	fi

	# io_uring: 5.19+ recommended
	kernel="$(uname -r)"
	kmaj="${kernel%%.*}"
	kmin="${kernel#*.}"
	kmin="${kmin%%[!0-9]*}"
	if [ "$kmaj" -lt 5 ] 2>/dev/null || { [ "$kmaj" -eq 5 ] && [ "$kmin" -lt 19 ]; } 2>/dev/null; then
		warn "kernel $kernel is older than 5.19; crabkit needs io_uring and 5.19+ is recommended"
	fi
	TARGET="$ARCH-unknown-linux-$LIBC"
	;;
Darwin)
	case "$MACHINE" in
	arm64 | aarch64) TARGET=aarch64-apple-darwin ;;
	*) die "Intel Macs are not supported: macOS releases cover Apple Silicon (arm64) only; this is $MACHINE" ;;
	esac
	;;
*) die "unsupported OS $OS: crabkit runs on Linux (production) and macOS on Apple Silicon (development)" ;;
esac

# version
if [ -z "$VERSION" ]; then
	latest="$(fetch_url "https://github.com/$REPO/releases/latest")" || die "could not look up the latest release"
	VERSION="${latest##*/}"
	case "$VERSION" in
	v*) ;;
	*) die "could not find the latest release (got '$latest'); set CRABKIT_VERSION" ;;
	esac
fi
case "$VERSION" in
v*) ;;
*) VERSION="v$VERSION" ;;
esac

NAME="crabkit-$VERSION-$TARGET"
BASE="https://github.com/$REPO/releases/download/$VERSION"

tmp="$(mktemp -d 2>/dev/null || mktemp -d -t crabkit)"
trap 'rm -rf "$tmp"' EXIT INT TERM

say "downloading $NAME"
fetch "$BASE/$NAME.tar.gz" "$tmp/$NAME.tar.gz" || die "download failed: $BASE/$NAME.tar.gz"
fetch "$BASE/SHA256SUMS" "$tmp/SHA256SUMS" || die "download failed: $BASE/SHA256SUMS"

expected="$(grep " $NAME.tar.gz\$" "$tmp/SHA256SUMS" | cut -d' ' -f1)"
[ -n "$expected" ] || die "$NAME.tar.gz is not listed in SHA256SUMS"
if command -v sha256sum >/dev/null 2>&1; then
	actual="$(sha256sum "$tmp/$NAME.tar.gz" | cut -d' ' -f1)"
elif command -v shasum >/dev/null 2>&1; then
	actual="$(shasum -a 256 "$tmp/$NAME.tar.gz" | cut -d' ' -f1)"
else
	die "sha256sum or shasum is required to verify the download"
fi
[ "$expected" = "$actual" ] || die "checksum mismatch for $NAME.tar.gz (expected $expected, got $actual)"
say "checksum verified"

tar -xzf "$tmp/$NAME.tar.gz" -C "$tmp"
[ -f "$tmp/$NAME/crabkit" ] || die "archive does not contain $NAME/crabkit"

# install location
SUDO=""
if [ -z "$INSTALL_DIR" ]; then
	INSTALL_DIR=/usr/local/bin
	if [ ! -w "$INSTALL_DIR" ] && [ "$(id -u)" -ne 0 ]; then
		if command -v sudo >/dev/null 2>&1; then
			SUDO=sudo
		else
			INSTALL_DIR="$HOME/.local/bin"
		fi
	fi
elif [ -d "$INSTALL_DIR" ] && [ ! -w "$INSTALL_DIR" ] && [ "$(id -u)" -ne 0 ]; then
	command -v sudo >/dev/null 2>&1 && SUDO=sudo
fi

[ -n "$SUDO" ] && say "installing to $INSTALL_DIR (using sudo)" || say "installing to $INSTALL_DIR"
$SUDO mkdir -p "$INSTALL_DIR"
$SUDO install -m 0755 "$tmp/$NAME/crabkit" "$INSTALL_DIR/crabkit"

say "installed $("$INSTALL_DIR/crabkit" --version 2>/dev/null || echo "crabkit $VERSION")"
case ":$PATH:" in
*":$INSTALL_DIR:"*) ;;
*) warn "$INSTALL_DIR is not on your PATH; add it, or run $INSTALL_DIR/crabkit" ;;
esac

cat <<EOF

  Try it:     crabkit --dev
  Token:      crabkit --dev create-join-token --room demo --identity alice
  Your config: crabkit --config livekit.yaml
  Docs:       https://crabkit.sockudo.io/docs/quick-start/

  Deployment files (systemd, Kubernetes, seccomp) ship in the release archive:
  $BASE/$NAME.tar.gz
EOF
