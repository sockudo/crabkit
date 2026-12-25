#!/usr/bin/env bash
# Requires OpenSSL and a TLS-enabled valkey-server on PATH.
set -euo pipefail
umask 077
export VALKEY_CERT_DIR
VALKEY_CERT_DIR=$(mktemp -d)
export VALKEY_TLS_PORT=${VALKEY_TLS_PORT:-16479}
cleanup() {
  if [[ -n ${pid:-} ]]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  rm -rf -- "$VALKEY_CERT_DIR"
}
trap cleanup EXIT
(
  cd "$VALKEY_CERT_DIR"
  for ca in ca other; do
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 1 \
      -subj "/CN=$ca" -keyout "$ca.key" -out "$ca.crt" -addext "basicConstraints=critical,CA:TRUE"
  done
  printf '%s\n' 'subjectAltName=DNS:valkey.test,DNS:localhost' 'extendedKeyUsage=serverAuth' >server.ext
  echo 'extendedKeyUsage=clientAuth' >client.ext
  for role in server client; do
    openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
      -keyout "$role.key" -subj "/CN=$role" -out "$role.csr"
    openssl x509 -req -in "$role.csr" -CA ca.crt -CAkey ca.key -CAcreateserial \
      -days 1 -extfile "$role.ext" -out "$role.crt"
  done
)
valkey-server --dir "$VALKEY_CERT_DIR" --bind 127.0.0.1 --port 0 --tls-port "$VALKEY_TLS_PORT" \
  --tls-ca-cert-file "$VALKEY_CERT_DIR/ca.crt" --tls-cert-file "$VALKEY_CERT_DIR/server.crt" \
  --tls-key-file "$VALKEY_CERT_DIR/server.key" --tls-auth-clients yes --save "" --appendonly no &
pid=$!
for _ in {1..100}; do
  kill -0 "$pid"
  if (exec 3<>/dev/tcp/127.0.0.1/"$VALKEY_TLS_PORT") 2>/dev/null; then break; fi
  sleep 0.05
done
cargo test --locked -p crabkit-redis --test mtls -- --include-ignored
