#!/bin/bash
# Optimized Docker test runner - uses existing build cache

set -e

echo "🐳 Running integration tests in Docker (optimized)..."
echo ""

WORKSPACE_ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
echo "📁 Workspace root: $WORKSPACE_ROOT"
echo ""

# Check if test image exists
if ! docker images | grep -q "usc-service-22-test"; then
    echo "📦 Building test image (first time only)..."
    docker build -t usc-service-22-test -f- "$WORKSPACE_ROOT" <<'EOF'
FROM rustlang/rust:nightly-bookworm

RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    cmake \
    protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace

COPY Cargo.toml Cargo.lock ./
COPY shared ./shared
COPY usc-22-rust-services/service-22-kafka-messaging ./usc-22-rust-services/service-22-kafka-messaging

WORKDIR /workspace/usc-22-rust-services/service-22-kafka-messaging

RUN cargo build --tests --release || true

CMD ["cargo", "test", "--test", "integration", "--", "--ignored", "--nocapture"]
EOF
else
    echo "✅ Using cached test image"
fi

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
