# Copyright (c) 2026 Rajnish Kumar (Rautiq Pay). All Rights Reserved.
# Unauthorized copying, redistribution, or commercial use is subject to the LICENSE file in the repository root.

# Stage 1: Build optimized release binary
FROM rust:slim AS builder
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config libssl-dev ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY rust-router/Cargo.toml rust-router/Cargo.lock ./
COPY rust-router/src ./src

RUN cargo build --release && \
    BIN=$(find target/release -maxdepth 1 -type f -executable ! -name "*.so" ! -name "*.d" | head -n 1) && \
    cp "$BIN" /usr/local/bin/rautiq-router

# Stage 2: Minimal runtime image
FROM debian:bookworm-slim
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /usr/local/bin/rautiq-router /usr/local/bin/rautiq-router

EXPOSE 8080
ENV RUST_LOG=info

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD curl -f http://localhost:8080/health || exit 1

CMD ["rautiq-router"]