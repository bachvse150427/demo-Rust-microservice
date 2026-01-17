#!/bin/bash
# Run integration tests inside Docker container with access to infrastructure

set -e

echo "🐳 Running integration tests in Docker container..."
echo ""

# Get workspace root (3 levels up from tests directory)
WORKSPACE_ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
echo "📁 Workspace root: $WORKSPACE_ROOT"
echo ""

# Build test image if needed
echo "📦 Building test image..."
docker build -t usc-service-22-test -f- "$WORKSPACE_ROOT" <<'EOF'
FROM rustlang/rust:nightly-bookworm

# Install system dependencies
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    cmake \
    protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace

# Copy workspace files
COPY Cargo.toml Cargo.lock ./
COPY shared ./shared
COPY usc-22-rust-services/service-22-kafka-messaging ./usc-22-rust-services/service-22-kafka-messaging

# Set working directory to service
WORKDIR /workspace/usc-22-rust-services/service-22-kafka-messaging

# Pre-build dependencies (cache layer)
RUN cargo build --tests --release || true

CMD ["cargo", "test", "--test", "integration", "--", "--ignored", "--nocapture"]
EOF

echo ""
echo "🧪 Running tests..."
docker run --rm \
  --network docker_usc-network \
  -e INTEGRATION_TESTS=true \
  -e DOCKER_CONTAINER=true \
  -e RUST_LOG=info \
  -e SCYLLADB_TEST_HOSTS=scylladb-node1:9042,scylladb-node2:9042 \
  -e KAFKA_TEST_BROKERS=kafka-broker-1:9092 \
  -e REDIS_PASSWORD=usc-platform-redis-secret-2025-11-30 \
  -e TOKEN_SECRET=default-token-secret-min-32-chars-required-for-kafka-service \
  usc-service-22-test

echo ""
echo "✅ Tests completed!"
