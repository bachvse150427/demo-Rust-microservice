#!/bin/bash
# Run integration tests inside service-22 container

set -e

echo "🧪 Running Kafka Integration Tests in Container"
echo "================================================"

# Check if container is running
if ! docker ps | grep -q usc-kafka-messaging-rust; then
    echo "❌ Service-22 container is not running"
    echo "Start it with: docker-compose up -d service-22-kafka-messaging"
    exit 1
fi

# Check if Kafka is accessible
echo "🔍 Checking Kafka connectivity..."
if docker exec usc-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list > /dev/null 2>&1; then
    echo "✅ Kafka is accessible"
else
    echo "❌ Kafka is not accessible"
    exit 1
fi

echo ""
echo "📋 Test Configuration:"
echo "  - INTEGRATION_TESTS: true"
echo "  - KAFKA_TEST_BROKERS: localhost:9092"
echo ""

# Note: Tests need to be run on host with cargo, not in container
# Container doesn't have cargo or test binaries
echo "ℹ️  Note: Integration tests need to be run on the host machine"
echo "   with cargo installed, not inside the container."
echo ""
echo "To run tests:"
echo "  1. Ensure cargo is installed on host"
echo "  2. Run: cd usc-22-rust-services/service-22-kafka-messaging"
echo "  3. Run: export INTEGRATION_TESTS=true"
echo "  4. Run: export KAFKA_TEST_BROKERS=localhost:9092"
echo "  5. Run: cargo test --test integration kafka -- --ignored"
echo ""

