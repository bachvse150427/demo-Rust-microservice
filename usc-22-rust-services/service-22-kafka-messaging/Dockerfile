# Build stage
# Use rust:1.89-bookworm to ensure GLIBC 2.36 compatibility (matches runtime image)
# This ensures binary is built with GLIBC 2.36, compatible with debian:12-slim runtime
# Using Rust 1.89 to support clickhouse 0.14 (requires rustc 1.89.0)
FROM rust:1.89-bookworm AS builder

# Update and upgrade all packages to patch vulnerabilities in base image
RUN apt-get update && apt-get upgrade -y && rm -rf /var/lib/apt/lists/*

# Install build dependencies
# libprotobuf-dev provides google/protobuf well-known types (timestamp.proto, struct.proto, etc.)
RUN apt-get update && apt-get install -y --no-install-recommends \
    protobuf-compiler \
    libprotobuf-dev \
    cmake \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app

# Copy workspace files
COPY Cargo.toml Cargo.lock ./
COPY shared ./shared
COPY usc-22-rust-services ./usc-22-rust-services

# Build the service (from workspace root, build only this service)
# SCYLLADB_NODES is provided via build args (not hardcoded for security)
# Build with ScyllaDB support
ARG SCYLLADB_NODES
ENV SCYLLADB_NODES=${SCYLLADB_NODES}
RUN cargo build --release -p service_22_kafka_messaging

# Runtime stage
# Using debian:12-slim (Debian 12 = Bookworm) for specific version pinning
FROM debian:12-slim

# Update and upgrade all packages to patch vulnerabilities in base image
RUN apt-get update && apt-get upgrade -y && rm -rf /var/lib/apt/lists/*

# Install runtime dependencies
# - python3 and pip for cqlsh (ScyllaDB client for database initialization)
# - netcat-openbsd for healthcheck port testing
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    bash \
    python3 \
    python3-pip \
    netcat-openbsd \
    && rm -rf /var/lib/apt/lists/*

# Install cqlsh (ScyllaDB/Cassandra client) for database initialization
# Use --break-system-packages flag for Debian bookworm (PEP 668 compliance)
RUN pip3 install --no-cache-dir --break-system-packages cqlsh

WORKDIR /app

# Copy service binary
COPY --from=builder /app/target/release/service_22_kafka_messaging /app/service_22_kafka_messaging

# Copy database initialization script and migrations
COPY usc-22-rust-services/service-22-kafka-messaging/migrations /app/migrations
COPY usc-22-rust-services/service-22-kafka-messaging/configs /app/configs

# Make init-database.sh executable (if exists)
RUN if [ -f /app/migrations/init-database.sh ]; then chmod +x /app/migrations/init-database.sh; fi

EXPOSE 8022

# Create startup script that runs init-database.sh then starts service
# Can be disabled with SKIP_DB_INIT=true environment variable
RUN echo '#!/bin/bash\n\
set -e\n\
export DOCKER_MODE=true\n\
\n\
# Run database initialization unless SKIP_DB_INIT=true\n\
if [ "${SKIP_DB_INIT:-false}" != "true" ]; then\n\
    if [ -f /app/migrations/init-database.sh ]; then\n\
        echo "[INFO] Running database initialization..."\n\
        /app/migrations/init-database.sh || {\n\
            echo "[WARN] Database initialization failed, but continuing..."\n\
        }\n\
    else\n\
        echo "[INFO] No database initialization script found, skipping..."\n\
    fi\n\
else\n\
    echo "[INFO] Skipping database initialization (SKIP_DB_INIT=true)"\n\
fi\n\
\n\
echo "[INFO] Starting service..."\n\
exec /app/service_22_kafka_messaging "$@"\n\
' > /app/docker-start.sh && chmod +x /app/docker-start.sh

# Default: Enable database initialization
ENV SKIP_DB_INIT=false

CMD ["/app/docker-start.sh"]

