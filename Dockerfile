# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder

# The rustls stack pulls in aws-lc-sys, whose C sources are built with CMake.
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Build the dependencies behind a dummy binary first, so a change to the
# source does not force a rebuild of all crates.
COPY Cargo.toml Cargo.lock ./
RUN mkdir src \
    && echo 'fn main() {}' > src/powerlog.rs \
    && cargo build --release \
    && rm -rf src

COPY src ./src
RUN touch src/powerlog.rs \
    && cargo build --release

FROM debian:bookworm-slim

# CA certificates are needed when INFLUX_URL uses https.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --no-create-home powerlog

COPY --from=builder /app/target/release/powerlog /usr/local/bin/powerlog

USER powerlog

ENTRYPOINT ["/usr/local/bin/powerlog"]
