#!/bin/bash
# Run Schema Registry gRPC Integration Tests
# This script runs the Rust integration tests for Schema Registry service

set -e

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Schema Registry Integration Tests${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""

# Check if running in Docker or locally
if [ -f "/.dockerenv" ] || [ -n "${DOCKER_CONTAINER}" ]; then
    echo -e "${YELLOW}Running in Docker container${NC}"
    TEST_MODE="docker"
else
    echo -e "${YELLOW}Running on host${NC}"
    TEST_MODE="host"
fi

# Set test environment variables
export INTEGRATION_TESTS=true
export GRPC_TEST_ADDR="${GRPC_TEST_ADDR:-127.0.0.1:8022}"
export SCYLLADB_TEST_HOSTS="${SCYLLADB_TEST_HOSTS:-localhost:9042}"
export SCYLLADB_TEST_KEYSPACE="${SCYLLADB_TEST_KEYSPACE:-kafka_db}"
export SCHEMA_REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"
export KAFKA_TEST_BROKERS="${KAFKA_TEST_BROKERS:-localhost:9092}"
export TOKEN_SECRET="${TOKEN_SECRET:-default-token-secret-min-32-chars-required-for-kafka-service}"
export OPAQUE_TOKEN_SECRET="${OPAQUE_TOKEN_SECRET:-${TOKEN_SECRET}}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-/tmp/service-22-kafka-messaging-target-host}"

echo -e "${GREEN}Test Configuration:${NC}"
echo "  GRPC_TEST_ADDR: ${GRPC_TEST_ADDR}"
echo "  SCYLLADB_TEST_HOSTS: ${SCYLLADB_TEST_HOSTS}"
echo "  SCYLLADB_TEST_KEYSPACE: ${SCYLLADB_TEST_KEYSPACE}"
echo "  SCHEMA_REGISTRY_URL: ${SCHEMA_REGISTRY_URL}"
echo "  KAFKA_TEST_BROKERS: ${KAFKA_TEST_BROKERS}"
echo ""

# Check if service is accessible (using port check - works in production)
echo -e "${YELLOW}Checking service availability...${NC}"
HOST=$(echo "${GRPC_TEST_ADDR}" | cut -d: -f1)
PORT=$(echo "${GRPC_TEST_ADDR}" | cut -d: -f2)
if timeout 2 nc -z "${HOST}" "${PORT}" > /dev/null 2>&1; then
    echo -e "${GREEN}✓ Service is accessible at ${GRPC_TEST_ADDR}${NC}"
    echo -e "${YELLOW}Note: Running in production mode (proto-based tests)${NC}"
else
    echo -e "${RED}✗ Service is not accessible at ${GRPC_TEST_ADDR}${NC}"
    echo "  Make sure service-22-kafka-messaging is running"
    exit 1
fi
echo ""

# Run tests
echo -e "${GREEN}Running Schema Registry integration tests...${NC}"
echo ""

if [ "$TEST_MODE" = "docker" ]; then
    # Running in Docker - use cargo directly
    cargo test --test integration \
        integration::grpc::schema_registry \
        -- --ignored --nocapture --test-threads=1
else
    # Running on host - try to use cargo or docker exec
    if command -v cargo &> /dev/null; then
        cargo test --test integration \
            integration::grpc::schema_registry \
            -- --ignored --nocapture --test-threads=1
    else
        echo -e "${YELLOW}⚠ cargo not found on host${NC}"
        echo -e "${YELLOW}Running tests in Docker container...${NC}"
        cd "$(dirname "$0")/../.."
        docker-compose exec -T service-22-kafka-messaging \
            sh -c "cd /app && cargo test --test integration integration::grpc::schema_registry -- --ignored --nocapture --test-threads=1" || {
            echo -e "${RED}✗ Failed to run tests in Docker${NC}"
            echo "  Make sure docker-compose is running and service-22-kafka-messaging container exists"
            exit 1
        }
    fi
fi

echo ""
echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Tests Complete${NC}"
echo -e "${GREEN}========================================${NC}"

