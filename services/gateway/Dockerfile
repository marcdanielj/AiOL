# AiOL Gateway Dockerfile — Multi-stage Rust build
FROM rust:1.83-bookworm AS builder

WORKDIR /app
COPY services/gateway/Cargo.toml services/gateway/build.rs ./services/gateway/
COPY proto/ ./proto/

# Create dummy main.rs for dependency caching
RUN mkdir -p services/gateway/src/gen && \
    echo "fn main() {}" > services/gateway/src/main.rs

WORKDIR /app/services/gateway
RUN cargo build --release 2>/dev/null || true

# Copy real source and rebuild
COPY services/gateway/src/ ./src/
RUN touch src/main.rs && cargo build --release

# ─── Runtime ─────────────────────────────────────────────────

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates libssl3 && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/services/gateway/target/release/aiol-gateway /usr/local/bin/aiol-gateway

EXPOSE 9000
ENTRYPOINT ["aiol-gateway"]
