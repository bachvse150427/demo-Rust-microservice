#!/bin/bash
# Quick Docker test - runs tests in existing container without rebuilding

set -e

echo "🧪 Running quick integration tests in Docker..."
echo ""

# Run tests in the existing service container
docker exec -e INTEGRATION_TESTS=true \
  -e DOCKER_CONTAINER=true \
  -e RUST_LOG=info \
  usc-kafka-messaging-rust \
  cargo test --test integration -- --ignored --nocapture

echo ""
echo "✅ Tests completed!"
