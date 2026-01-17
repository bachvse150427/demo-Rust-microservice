#!/bin/bash
# Run integration tests using Docker build stage
# This script uses the builder image to run tests

set -e

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Running Schema Registry Integration Tests${NC}"
echo -e "${GREEN}Using Docker Build Stage${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""

# Get script directory
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SERVICE_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
PROJECT_ROOT="$(cd "$SERVICE_ROOT/.." && pwd)"
WORKSPACE_ROOT="$(cd "$PROJECT_ROOT/.." && pwd)"

echo -e "${YELLOW}Service Root: ${SERVICE_ROOT}${NC}"
echo -e "${YELLOW}Project Root: ${PROJECT_ROOT}${NC}"
echo -e "${YELLOW}Workspace Root: ${WORKSPACE_ROOT}${NC}"
echo ""

# Set test environment variables
export INTEGRATION_TESTS=true
export GRPC_TEST_ADDR=127.0.0.1:8022
export SCYLLADB_TEST_HOSTS=host.docker.internal:9042
export SCYLLADB_TEST_KEYSPACE=kafka_db
export SCHEMA_REGISTRY_URL=http://host.docker.internal:8081
export KAFKA_TEST_BROKERS=host.docker.internal:9092
export TOKEN_SECRET="${TOKEN_SECRET:-default-token-secret-min-32-chars-required-for-kafka-service}"
export OPAQUE_TOKEN_SECRET="${OPAQUE_TOKEN_SECRET:-${TOKEN_SECRET}}"
CONTAINER_TARGET_DIR="/tmp/service-22-kafka-messaging-target"

echo -e "${GREEN}Test Configuration:${NC}"
echo "  INTEGRATION_TESTS: ${INTEGRATION_TESTS}"
echo "  GRPC_TEST_ADDR: ${GRPC_TEST_ADDR}"
echo "  SCYLLADB_TEST_HOSTS: ${SCYLLADB_TEST_HOSTS}"
echo "  SCYLLADB_TEST_KEYSPACE: ${SCYLLADB_TEST_KEYSPACE}"
echo "  SCHEMA_REGISTRY_URL: ${SCHEMA_REGISTRY_URL}"
echo "  KAFKA_TEST_BROKERS: ${KAFKA_TEST_BROKERS}"
echo ""

# Check if services are accessible from host
echo -e "${YELLOW}Checking service accessibility...${NC}"

# Schema Registry check
if curl -s http://localhost:8081/subjects > /dev/null 2>&1; then
    echo -e "${GREEN}✓ Schema Registry accessible${NC}"
else
    echo -e "${YELLOW}⚠ Schema Registry not accessible at localhost:8081${NC}"
fi

# ScyllaDB check (with container name alternatives)
SCYLLADB_FOUND=0
for container_name in usc-scylladb scylladb kafka-scylladb service-22-scylladb; do
    if docker ps --filter "name=$container_name" --quiet 2>/dev/null | grep -q .; then
        if docker exec "$container_name" cqlsh -e "DESCRIBE KEYSPACE kafka_db;" > /dev/null 2>&1; then
            echo -e "${GREEN}✓ ScyllaDB accessible (container: $container_name)${NC}"
            SCYLLADB_FOUND=1
            break
        fi
    fi
done

if [ $SCYLLADB_FOUND -eq 0 ]; then
    echo -e "${YELLOW}⚠ ScyllaDB not accessible from Docker${NC}"
    echo -e "${YELLOW}  Containers running: $(docker ps --format '{{.Names}}' 2>/dev/null | tr '\n' ', ' || echo 'none')${NC}"
    echo -e "${YELLOW}  Tests may fail if they require ScyllaDB from within Docker container${NC}"
fi

# Service-22 check (use nc via docker or from host)
if command -v nc &> /dev/null && timeout 2 nc -z localhost 8022 > /dev/null 2>&1; then
    echo -e "${GREEN}✓ Service-22 gRPC accessible from host${NC}"
elif docker run --rm --network host --entrypoint nc busybox -z localhost 8022 > /dev/null 2>&1; then
    echo -e "${GREEN}✓ Service-22 gRPC accessible via Docker${NC}"
else
    echo -e "${YELLOW}⚠ Service-22 gRPC not accessible${NC}"
fi
echo ""

# Run tests using Docker build stage
echo -e "${GREEN}Running tests in Docker build stage...${NC}"
echo ""

cd "$WORKSPACE_ROOT"

docker run --rm \
    --network host \
    -e INTEGRATION_TESTS=true \
    -e GRPC_TEST_ADDR=127.0.0.1:8022 \
    -e SCYLLADB_TEST_HOSTS=host.docker.internal:9042 \
    -e SCYLLADB_TEST_KEYSPACE=kafka_db \
    -e SCHEMA_REGISTRY_URL=http://host.docker.internal:8081 \
    -e KAFKA_TEST_BROKERS=host.docker.internal:9092 \
    -e TOKEN_SECRET="$TOKEN_SECRET" \
    -e OPAQUE_TOKEN_SECRET="$OPAQUE_TOKEN_SECRET" \
    -e CARGO_TARGET_DIR="$CONTAINER_TARGET_DIR" \
    -v "$(pwd):/workspace" \
    -w /workspace/usc-22-rust-services/service-22-kafka-messaging \
    rust:bookworm \
    bash -c "
        set -euo pipefail && \
        apt-get update -qq && \
        apt-get install -y -qq protobuf-compiler cmake pkg-config libssl-dev > /dev/null 2>&1 && \
        mkdir -p $CONTAINER_TARGET_DIR && \
        cargo test --test integration \
            integration::grpc::schema_registry \
            -- --ignored --nocapture --test-threads=1
    "

echo ""
echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Tests Complete${NC}"
echo -e "${GREEN}========================================${NC}"

