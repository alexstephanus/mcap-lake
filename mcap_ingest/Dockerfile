FROM rust:1-bookworm AS builder

WORKDIR /build
COPY . .
RUN cargo build --release --bin ingest-batch --bin ingest-worker

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libssl3 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/ingest-batch /usr/local/bin/ingest-batch
COPY --from=builder /build/target/release/ingest-worker /usr/local/bin/ingest-worker

# Batch is the default; the worker-mode service overrides the entrypoint to ingest-worker.
ENTRYPOINT ["ingest-batch"]
