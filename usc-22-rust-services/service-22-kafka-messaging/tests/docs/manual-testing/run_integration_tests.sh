#!/bin/bash
# Run Kafka integration tests with CLI fallback

set -e

echo "🧪 Running Kafka Integration Tests with CLI Fallback"
echo "=================================================="

# Check if integration tests are enabled
if [ -z "$INTEGRATION_TESTS" ]; then
    echo "⚠️  INTEGRATION_TESTS not set. Set INTEGRATION_TESTS=true to run tests."
    exit 0
fi

# Set Kafka brokers if not set
export KAFKA_TEST_BROKERS=${KAFKA_TEST_BROKERS:-localhost:9092}

echo "📋 Configuration:"
echo "  - INTEGRATION_TESTS: $INTEGRATION_TESTS"
echo "  - KAFKA_TEST_BROKERS: $KAFKA_TEST_BROKERS"
echo ""

# Check if Kafka is accessible
echo "🔍 Checking Kafka connectivity..."
if docker exec usc-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list > /dev/null 2>&1; then
    echo "✅ Kafka is accessible"
else
    echo "❌ Kafka is not accessible. Please ensure Kafka container is running."
    exit 1
fi

echo ""
echo "🚀 Running Kafka integration tests..."
echo ""

# Run tests with reduced concurrency to avoid overwhelming Kafka
# --test-threads=1 ensures tests run sequentially to prevent concurrent producer timeouts
cargo test --test integration kafka -- --ignored --nocapture --test-threads=1

echo ""
echo "✅ Tests completed!"
echo ""
echo "📊 Check results above for test status."

