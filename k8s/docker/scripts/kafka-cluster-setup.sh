#!/bin/bash
# Kafka Cluster Setup Script
# Sets up Kafka cluster with 3 brokers in KRaft mode and creates essential topics

set -e

echo "🚀 Setting up Kafka cluster with 3 brokers..."

# Wait for all Kafka brokers to be ready
echo "⏳ Waiting for Kafka brokers to be ready..."
for i in {1..60}; do
    if docker exec usc-kafka-broker-1 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka-broker-1:9092 >/dev/null 2>&1 && \
       docker exec usc-kafka-broker-2 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka-broker-2:9092 >/dev/null 2>&1 && \
       docker exec usc-kafka-broker-3 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka-broker-3:9092 >/dev/null 2>&1; then
        echo "✅ All Kafka brokers are ready!"
        break
    fi
    echo "⏳ Waiting for Kafka brokers... (attempt $i/60)"
    sleep 5
done

# Check cluster status
echo "📊 Checking Kafka cluster status..."
docker exec usc-kafka-broker-1 /opt/kafka/bin/kafka-metadata-shell.sh --snapshot /var/lib/kafka/data/__cluster_metadata-0/00000000000000000000.log --print-brokers || true

# Create essential topics for USC Platform
echo "📝 Creating essential Kafka topics..."

# USC Platform Event Topics
TOPICS=(
    # Core Platform Events
    "usc.platform.events:3:3"
    "usc.platform.metrics:3:3"
    "usc.platform.logs:3:3"
    
    # Service-specific Topics
    "usc.auth.events:3:3"
    "usc.user.events:3:3"
    "usc.blockchain.events:3:3"
    "usc.wallet.events:3:3"
    "usc.cache.events:3:3"
    "usc.social.events:3:3"
    "usc.commerce.events:3:3"
    "usc.notification.events:3:3"
    
    # Analytics and Monitoring
    "usc.analytics.events:3:3"
    "usc.monitoring.alerts:3:3"
    "usc.security.events:3:3"
    
    # Real-time Features
    "usc.realtime.messages:6:3"
    "usc.realtime.notifications:6:3"
    
    # Dead Letter Queues
    "usc.dlq.failed-events:3:3"
    "usc.dlq.retry-events:3:3"
)

for topic_config in "${TOPICS[@]}"; do
    IFS=':' read -r topic_name partitions replication_factor <<< "$topic_config"
    
    echo "Creating topic: $topic_name (partitions: $partitions, replication: $replication_factor)"
    
    docker exec usc-kafka-broker-1 /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092 \
        --create \
        --topic "$topic_name" \
        --partitions "$partitions" \
        --replication-factor "$replication_factor" \
        --config min.insync.replicas=2 \
        --config retention.ms=604800000 \
        --config compression.type=lz4 \
        --if-not-exists || echo "⚠️  Topic $topic_name already exists or failed to create"
done

# List all topics
echo "📋 Listing all Kafka topics..."
docker exec usc-kafka-broker-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092 \
    --list

# Show cluster information
echo "🔍 Kafka cluster information:"
docker exec usc-kafka-broker-1 /opt/kafka/bin/kafka-broker-api-versions.sh \
    --bootstrap-server kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092 | head -5

echo "✅ Kafka cluster setup completed successfully!"
echo ""
echo "🔗 Connection Details:"
echo "  Bootstrap Servers: kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092"
echo "  External Access: localhost:29092,localhost:29093,localhost:29094"
echo "  Schema Registry: http://localhost:8081"
echo ""
echo "🧪 Test the cluster:"
echo "  docker exec usc-kafka-broker-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka-broker-1:9092 --topic usc.platform.events"
echo "  docker exec usc-kafka-broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-broker-1:9092 --topic usc.platform.events --from-beginning"