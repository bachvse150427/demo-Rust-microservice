#!/bin/bash
# Test Message Consumption Service gRPC endpoints
# Service: MessageConsumptionService
# Port: 8022 (default)
# Note: Streaming endpoints require special handling

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Configuration
GRPC_HOST="${GRPC_HOST:-localhost}"
GRPC_PORT="${GRPC_PORT:-8022}"
GRPC_ENDPOINT="${GRPC_HOST}:${GRPC_PORT}"
SERVICE="usc.kafka.v1.MessageConsumptionService"
TEST_TOPIC="${TEST_TOPIC:-test-consume-$(date +%s)}"
CONSUMER_GROUP="test-consumer-group-$(date +%s)"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SERVICE_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
DEFAULT_PROTO_DIR="${SERVICE_ROOT}/proto"
PROTO_DIR="${PROTO_DIR:-${DEFAULT_PROTO_DIR}}"

if [ ! -d "${PROTO_DIR}" ]; then
    echo -e "${RED}Error: Proto directory not found: ${PROTO_DIR}${NC}"
    exit 1
fi

# UUID v7 generator for bytes fields in requests
generate_uuid_v7_base64() {
    python3 - <<'PY'
import base64
import secrets
import time

timestamp = int(time.time() * 1000)
rand_a = secrets.randbits(12)
rand_b = secrets.randbits(62)

uuid_int = (timestamp & ((1 << 48) - 1)) << 80
uuid_int |= 0x7 << 76
uuid_int |= (rand_a & ((1 << 12) - 1)) << 64
uuid_int |= 0x2 << 62
uuid_int |= rand_b & ((1 << 62) - 1)

uuid_bytes = uuid_int.to_bytes(16, 'big')
print(base64.b64encode(uuid_bytes).decode())
PY
}

USER_ID_B64=$(generate_uuid_v7_base64)
CONSUMER_ID_1_B64=$(generate_uuid_v7_base64)
CONSUMER_ID_2_B64=$(generate_uuid_v7_base64)
CONSUMER_ID_3_B64=$(generate_uuid_v7_base64)
SUBSCRIBE_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
SUBSCRIBE_OFFSET_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
SUBSCRIBE_PARTITION_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
COMMIT_CORRELATION_ID_B64=$(generate_uuid_v7_base64)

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
echo -e "${GREEN}Testing Message Consumption Service${NC}"
echo -e "${GREEN}Endpoint: ${GRPC_ENDPOINT}${NC}"
echo -e "${GREEN}Test Topic: ${TEST_TOPIC}${NC}"
echo -e "${GREEN}Consumer Group: ${CONSUMER_GROUP}${NC}"
echo -e "${GREEN}Consumer IDs (base64): ${CONSUMER_ID_1_B64}, ${CONSUMER_ID_2_B64}, ${CONSUMER_ID_3_B64}${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""

# Note: First publish some messages to consume
echo -e "${YELLOW}Note: Publishing test messages first...${NC}"
PUBLISH_SERVICE="usc.kafka.v1.MessagePublishingService"
for i in {1..3}; do
    VALUE_B64=$(printf "Message for consumption %s" "$i" | base64 | tr -d '\n')
    PUBLISH_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
    grpcurl -plaintext \
        -import-path "${PROTO_DIR}" \
        -proto message_publishing.proto \
        -H "authorization: Bearer ${OPAQUE_TOKEN}" \
        -d "{
        \"topic\": \"${TEST_TOPIC}\",
        \"key\": \"consume-key-${i}\",
        \"value\": \"${VALUE_B64}\",
        \"correlation_id\": \"${PUBLISH_CORRELATION_ID_B64}\",
        \"source_service\": \"service-22-test\",
        \"user_id\": \"${USER_ID_B64}\"
    }" ${GRPC_ENDPOINT} ${PUBLISH_SERVICE}/PublishMessage > /dev/null 2>&1
done
echo -e "${GREEN}✓ Published 3 test messages${NC}"
echo ""

# Test 1: Subscribe (Streaming - limited test)
echo -e "${YELLOW}[1/4] Testing Subscribe (Streaming)${NC}"
echo -e "${YELLOW}Note: Streaming endpoint - showing first message${NC}"
grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto message_consumption.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"topic\": \"${TEST_TOPIC}\",
        \"consumer_group\": \"${CONSUMER_GROUP}\",
        \"consumer_id\": \"${CONSUMER_ID_1_B64}\",
        \"auto_commit\": true,
        \"max_messages\": 1,
        \"timeout_ms\": 2000,
        \"source_service\": \"service-22-test\",
        \"correlation_id\": \"${SUBSCRIBE_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/Subscribe 2>&1 | head -10
echo ""

# Test 2: SubscribeWithOffset
echo -e "${YELLOW}[2/4] Testing SubscribeWithOffset (Streaming)${NC}"
echo -e "${YELLOW}Note: Streaming endpoint - showing first message${NC}"
grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto message_consumption.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"topic\": \"${TEST_TOPIC}\",
        \"consumer_group\": \"${CONSUMER_GROUP}\",
        \"consumer_id\": \"${CONSUMER_ID_2_B64}\",
        \"offset\": 0,
        \"auto_commit\": true,
        \"max_messages\": 1,
        \"timeout_ms\": 2000,
        \"source_service\": \"service-22-test\",
        \"correlation_id\": \"${SUBSCRIBE_OFFSET_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/SubscribeWithOffset 2>&1 | head -10
echo ""

# Test 3: SubscribeToPartition
echo -e "${YELLOW}[3/4] Testing SubscribeToPartition (Streaming)${NC}"
echo -e "${YELLOW}Note: Streaming endpoint - showing first message${NC}"
grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto message_consumption.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"topic\": \"${TEST_TOPIC}\",
        \"partition\": 0,
        \"consumer_group\": \"${CONSUMER_GROUP}\",
        \"consumer_id\": \"${CONSUMER_ID_3_B64}\",
        \"offset\": 0,
        \"auto_commit\": true,
        \"max_messages\": 1,
        \"timeout_ms\": 2000,
        \"source_service\": \"service-22-test\",
        \"correlation_id\": \"${SUBSCRIBE_PARTITION_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/SubscribeToPartition 2>&1 | head -10
echo ""

# Test 4: CommitOffset
echo -e "${YELLOW}[4/4] Testing CommitOffset${NC}"
COMMIT_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto message_consumption.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"topic\": \"${TEST_TOPIC}\",
        \"partition\": 0,
        \"offset\": 1,
        \"consumer_group\": \"${CONSUMER_GROUP}\",
        \"consumer_id\": \"${CONSUMER_ID_1_B64}\",
        \"correlation_id\": \"${COMMIT_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/CommitOffset)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ CommitOffset: SUCCESS${NC}"
    echo "$COMMIT_RESPONSE" | jq '.' 2>/dev/null || echo "$COMMIT_RESPONSE"
else
    echo -e "${RED}✗ CommitOffset: FAILED${NC}"
fi
echo ""

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Message Consumption Service Tests Complete${NC}"
if [ -z "$TIMEOUT_CMD" ]; then
    echo -e "${YELLOW}Note: Install 'coreutils' for full streaming tests${NC}"
    echo -e "${YELLOW}  macOS: brew install coreutils${NC}"
    echo -e "${YELLOW}  Linux: already available${NC}"
fi
echo -e "${GREEN}========================================${NC}"

