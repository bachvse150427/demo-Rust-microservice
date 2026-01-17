#!/bin/bash
# Test Monitoring Service gRPC endpoints
# Service: MonitoringService
# Port: 8022 (default)

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Configuration
GRPC_HOST="${GRPC_HOST:-localhost}"
GRPC_PORT="${GRPC_PORT:-8022}"
GRPC_ENDPOINT="${GRPC_HOST}:${GRPC_PORT}"
SERVICE="usc.kafka.v1.MonitoringService"
TEST_TOPIC="${TEST_TOPIC:-test-monitoring-$(date +%s)}"
CONSUMER_GROUP="test-monitoring-group-$(date +%s)"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SERVICE_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
DEFAULT_PROTO_DIR="${SERVICE_ROOT}/proto"
PROTO_DIR="${PROTO_DIR:-${DEFAULT_PROTO_DIR}}"

if [ ! -d "${PROTO_DIR}" ]; then
    echo -e "${RED}Error: Proto directory not found: ${PROTO_DIR}${NC}"
    exit 1
fi

# Generate Opaque token
if [ -z "$OPAQUE_TOKEN" ]; then
    OPAQUE_TOKEN=$(bash "${SCRIPT_DIR}/generate_opaque_token.sh" 2>/dev/null)
    [ -z "$OPAQUE_TOKEN" ] && echo -e "${RED}Error: Failed to generate Opaque token${NC}" && exit 1
fi

# Production mode: Use proto files instead of reflection
USE_PROTO=${USE_PROTO:-true}

# Check if grpcurl is installed
if ! command -v grpcurl &> /dev/null; then
    echo -e "${RED}Error: grpcurl is not installed${NC}"
    echo "Install: brew install grpcurl (macOS) or download from https://github.com/fullstorydev/grpcurl"
    exit 1
fi

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Testing Monitoring Service${NC}"
echo -e "${GREEN}Endpoint: ${GRPC_ENDPOINT}${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""

# Test 1: GetMetrics
echo -e "${YELLOW}[1/3] Testing GetMetrics${NC}"
METRICS_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto monitoring.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d '{
        "metric_type": "cluster",
        "time_range": "1h",
        "include_details": true
    }' \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/GetMetrics)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ GetMetrics: SUCCESS${NC}"
    echo "$METRICS_RESPONSE" | jq '.' 2>/dev/null || echo "$METRICS_RESPONSE"
    
    # Extract key metrics
    BROKER_COUNT=$(echo "$METRICS_RESPONSE" | jq -r '.cluster_metrics.broker_count' 2>/dev/null || echo "N/A")
    TOPIC_COUNT=$(echo "$METRICS_RESPONSE" | jq -r '.cluster_metrics.topic_count' 2>/dev/null || echo "N/A")
    echo -e "${GREEN}Cluster: ${BROKER_COUNT} brokers, ${TOPIC_COUNT} topics${NC}"
else
    echo -e "${RED}✗ GetMetrics: FAILED${NC}"
fi
echo ""

# Test 2: GetConsumerLag
echo -e "${YELLOW}[2/3] Testing GetConsumerLag${NC}"
LAG_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto monitoring.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"consumer_group\": \"${CONSUMER_GROUP}\",
        \"topic\": \"${TEST_TOPIC}\",
        \"include_partitions\": true,
        \"time_range\": \"1h\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/GetConsumerLag)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ GetConsumerLag: SUCCESS${NC}"
    echo "$LAG_RESPONSE" | jq '.' 2>/dev/null || echo "$LAG_RESPONSE"
    
    TOTAL_LAG=$(echo "$LAG_RESPONSE" | jq -r '.total_lag' 2>/dev/null || echo "N/A")
    echo -e "${GREEN}Total Lag: ${TOTAL_LAG}${NC}"
else
    echo -e "${RED}✗ GetConsumerLag: FAILED${NC}"
fi
echo ""

# Test 3: GetTopicMetrics
echo -e "${YELLOW}[3/3] Testing GetTopicMetrics${NC}"
TOPIC_METRICS_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto monitoring.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"topic\": \"${TEST_TOPIC}\",
        \"time_range\": \"1h\",
        \"include_partitions\": true,
        \"include_consumers\": true
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/GetTopicMetrics)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ GetTopicMetrics: SUCCESS${NC}"
    echo "$TOPIC_METRICS_RESPONSE" | jq '.' 2>/dev/null || echo "$TOPIC_METRICS_RESPONSE"
    
    # Extract key metrics
    PARTITION_COUNT=$(echo "$TOPIC_METRICS_RESPONSE" | jq -r '.topic_metrics.partition_count' 2>/dev/null || echo "N/A")
    TOTAL_MESSAGES=$(echo "$TOPIC_METRICS_RESPONSE" | jq -r '.topic_metrics.total_messages' 2>/dev/null || echo "N/A")
    echo -e "${GREEN}Topic: ${PARTITION_COUNT} partitions, ${TOTAL_MESSAGES} messages${NC}"
else
    echo -e "${RED}✗ GetTopicMetrics: FAILED${NC}"
fi
echo ""

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Monitoring Service Tests Complete${NC}"
echo -e "${GREEN}========================================${NC}"

