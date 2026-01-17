#!/bin/bash
# Kafka Cluster Health Check Script
# Monitors Kafka cluster health, broker status, and topic replication

set -e

echo "🔍 Kafka Cluster Health Check"
echo "=============================="

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to check if a broker is responsive
check_broker() {
    local broker=$1
    local port=$2
    
    if docker exec "usc-kafka-broker-$broker" kafka-broker-api-versions.sh --bootstrap-server "kafka-broker-$broker:$port" >/dev/null 2>&1; then
        echo -e "${GREEN}✅ Broker $broker (kafka-broker-$broker:$port) - HEALTHY${NC}"
        return 0
    else
        echo -e "${RED}❌ Broker $broker (kafka-broker-$broker:$port) - UNHEALTHY${NC}"
        return 1
    fi
}

# Check individual brokers
echo -e "${BLUE}📊 Broker Status:${NC}"
healthy_brokers=0

if check_broker 1 9092; then ((healthy_brokers++)); fi
if check_broker 2 9092; then ((healthy_brokers++)); fi
if check_broker 3 9092; then ((healthy_brokers++)); fi

echo ""
echo -e "${BLUE}📈 Cluster Summary:${NC}"
echo "Healthy Brokers: $healthy_brokers/3"

if [ $healthy_brokers -eq 3 ]; then
    echo -e "${GREEN}✅ Cluster Status: HEALTHY${NC}"
elif [ $healthy_brokers -ge 2 ]; then
    echo -e "${YELLOW}⚠️  Cluster Status: DEGRADED (Minimum quorum available)${NC}"
else
    echo -e "${RED}❌ Cluster Status: CRITICAL (Insufficient brokers)${NC}"
fi

# If at least one broker is healthy, get cluster metadata
if [ $healthy_brokers -gt 0 ]; then
    echo ""
    echo -e "${BLUE}🔍 Cluster Metadata:${NC}"
    
    # Get cluster information
    echo "Cluster ID and Controller:"
    docker exec usc-kafka-broker-1 kafka-metadata-shell.sh \
        --snapshot /var/lib/kafka/data/__cluster_metadata-0/00000000000000000000.log \
        --print-brokers 2>/dev/null | head -10 || echo "Could not retrieve cluster metadata"
    
    echo ""
    echo "Topic List:"
    docker exec usc-kafka-broker-1 kafka-topics.sh \
        --bootstrap-server kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092 \
        --list 2>/dev/null | head -10 || echo "Could not retrieve topic list"
    
    echo ""
    echo "Topic Details (first 5 topics):"
    topics=$(docker exec usc-kafka-broker-1 kafka-topics.sh \
        --bootstrap-server kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092 \
        --list 2>/dev/null | head -5)
    
    for topic in $topics; do
        echo "📝 Topic: $topic"
        docker exec usc-kafka-broker-1 kafka-topics.sh \
            --bootstrap-server kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092 \
            --describe \
            --topic "$topic" 2>/dev/null | grep -E "(Topic:|Partition:|Leader:|Replicas:|Isr:)" | head -3 || echo "  Could not describe topic"
        echo ""
    done
fi

# Check Schema Registry
echo -e "${BLUE}📋 Schema Registry Status:${NC}"
if curl -s http://localhost:8081/subjects >/dev/null 2>&1; then
    echo -e "${GREEN}✅ Schema Registry - HEALTHY${NC}"
    schema_count=$(curl -s http://localhost:8081/subjects | jq '. | length' 2>/dev/null || echo "0")
    echo "Registered Schemas: $schema_count"
else
    echo -e "${RED}❌ Schema Registry - UNHEALTHY${NC}"
fi

# Performance metrics (if brokers are healthy)
if [ $healthy_brokers -gt 0 ]; then
    echo ""
    echo -e "${BLUE}📊 Performance Metrics:${NC}"
    
    # Get JVM metrics from broker 1
    echo "Broker 1 JVM Memory:"
    docker exec usc-kafka-broker-1 kafka-run-class.sh kafka.tools.JmxTool \
        --object-name java.lang:type=Memory \
        --attributes HeapMemoryUsage \
        --reporting-interval 1000 \
        --jmx-url service:jmx:rmi:///jndi/rmi://localhost:9999/jmxrmi 2>/dev/null | head -2 || echo "JMX metrics not available"
fi

# Connection test
echo ""
echo -e "${BLUE}🔗 Connection Test:${NC}"
if [ $healthy_brokers -gt 0 ]; then
    echo "Testing producer/consumer functionality..."
    
    # Test message production and consumption
    test_topic="usc.health.test"
    test_message="health-check-$(date +%s)"
    
    # Create test topic if it doesn't exist
    docker exec usc-kafka-broker-1 kafka-topics.sh \
        --bootstrap-server kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092 \
        --create \
        --topic "$test_topic" \
        --partitions 1 \
        --replication-factor $healthy_brokers \
        --if-not-exists >/dev/null 2>&1
    
    # Produce test message
    echo "$test_message" | docker exec -i usc-kafka-broker-1 kafka-console-producer.sh \
        --bootstrap-server kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092 \
        --topic "$test_topic" >/dev/null 2>&1
    
    # Consume test message
    consumed_message=$(docker exec usc-kafka-broker-1 timeout 5 kafka-console-consumer.sh \
        --bootstrap-server kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092 \
        --topic "$test_topic" \
        --from-beginning \
        --max-messages 1 2>/dev/null | tail -1)
    
    if [ "$consumed_message" = "$test_message" ]; then
        echo -e "${GREEN}✅ Producer/Consumer Test - PASSED${NC}"
    else
        echo -e "${RED}❌ Producer/Consumer Test - FAILED${NC}"
    fi
    
    # Clean up test topic
    docker exec usc-kafka-broker-1 kafka-topics.sh \
        --bootstrap-server kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092 \
        --delete \
        --topic "$test_topic" >/dev/null 2>&1 || true
else
    echo -e "${RED}❌ Cannot test connections - No healthy brokers${NC}"
fi

echo ""
echo -e "${BLUE}📋 Health Check Summary:${NC}"
echo "=============================="
echo "Timestamp: $(date)"
echo "Healthy Brokers: $healthy_brokers/3"

if [ $healthy_brokers -eq 3 ]; then
    echo -e "${GREEN}Overall Status: HEALTHY ✅${NC}"
    exit 0
elif [ $healthy_brokers -ge 2 ]; then
    echo -e "${YELLOW}Overall Status: DEGRADED ⚠️${NC}"
    exit 1
else
    echo -e "${RED}Overall Status: CRITICAL ❌${NC}"
    exit 2
fi