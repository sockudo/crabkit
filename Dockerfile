# syntax=docker/dockerfile:1.7
#
# Production image for crabkit.
#
#   docker build -t crabkit .
#   docker run --rm --network host \
#     --ulimit nofile=1048576:1048576 \
#     -v $PWD/livekit.yaml:/etc/crabkit/livekit.yaml:ro crabkit
#
# On x86_64 the binary targets x86-64-v3 (AVX2), as set in .cargo/config.toml;
# it builds for linux/arm64 as well.

ARG RUST_VERSION=1.100
FROM rust:${RUST_VERSION}-bookworm AS build
WORKDIR /src
RUN apt-get update \
 && apt-get install -y --no-install-recommends cmake clang \
 && rm -rf /var/lib/apt/lists/*
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p crabkit-server \
 && install -Dm755 target/release/crabkit /out/crabkit

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /out/crabkit /usr/local/bin/crabkit
# 7880 HTTP/WebSocket, 7881+ ICE/TCP (one per core), 7882+ ICE/UDP (one per core),
# 6789 Prometheus (when prometheus_port is set)
EXPOSE 7880/tcp 7881/tcp 7882/udp 6789/tcp
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/crabkit"]
CMD ["--config", "/etc/crabkit/livekit.yaml"]
