#!/bin/bash
# Test Topic Management Service gRPC endpoints
# Service: TopicManagementService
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
SERVICE="usc.kafka.v1.TopicManagementService"
TEST_TOPIC="test-topic-$(date +%s)"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SERVICE_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
DEFAULT_PROTO_DIR="${SERVICE_ROOT}/proto"
PROTO_DIR="${PROTO_DIR:-${DEFAULT_PROTO_DIR}}"

if [ ! -d "${PROTO_DIR}" ]; then
    echo -e "${RED}Error: Proto directory not found: ${PROTO_DIR}${NC}"
    exit 1
fi

# Generate UUID v7 bytes (base64 encoded) for topic/user/correlation IDs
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

TOPIC_ID_B64=$(generate_uuid_v7_base64)
USER_ID_B64=$(generate_uuid_v7_base64)
CREATE_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
GET_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
LIST_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
UPDATE_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
DELETE_CORRELATION_ID_B64=$(generate_uuid_v7_base64)

# Generate Opaque token for authentication
if [ -z "$OPAQUE_TOKEN" ]; then
    OPAQUE_TOKEN=$(bash "${SCRIPT_DIR}/generate_opaque_token.sh" < /dev/null 2>/dev/null)
    if [ -z "$OPAQUE_TOKEN" ]; then
        echo -e "${RED}Error: Failed to generate Opaque token${NC}"
        exit 1
    fi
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
echo -e "${GREEN}Testing Topic Management Service${NC}"
echo -e "${GREEN}Endpoint: ${GRPC_ENDPOINT}${NC}"
echo -e "${GREEN}Test Topic: ${TEST_TOPIC}${NC}"
echo -e "${GREEN}Topic ID (base64): ${TOPIC_ID_B64}${NC}"
echo -e "${GREEN}User ID (base64): ${USER_ID_B64}${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""

# Test 1: CreateTopic
echo -e "${YELLOW}[1/5] Testing CreateTopic${NC}"
CREATE_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto topic_management.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"topic_name\": \"${TEST_TOPIC}\",
        \"partitions\": 3,
        \"replication_factor\": 1,
        \"configs\": {
            \"retention.ms\": \"604800000\",
            \"compression.type\": \"snappy\"
        },
        \"description\": \"Test topic for integration testing\",
        \"owner_service\": \"service-22-kafka-messaging\",
        \"enable_compression\": true,
        \"retention_ms\": 604800000,
        \"cleanup_policy\": \"CLEANUP_POLICY_DELETE\",
        \"topic_id\": \"${TOPIC_ID_B64}\",
        \"user_id\": \"${USER_ID_B64}\",
        \"correlation_id\": \"${CREATE_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/CreateTopic)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ CreateTopic: SUCCESS${NC}"
    echo "$CREATE_RESPONSE" | jq '.' 2>/dev/null || echo "$CREATE_RESPONSE"
else
    echo -e "${RED}✗ CreateTopic: FAILED${NC}"
fi
echo ""

# Test 2: GetTopicInfo
echo -e "${YELLOW}[2/5] Testing GetTopicInfo${NC}"
GET_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto topic_management.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"topic_name\": \"${TEST_TOPIC}\",
        \"include_configs\": true,
        \"include_metrics\": true,
        \"correlation_id\": \"${GET_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/GetTopicInfo)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ GetTopicInfo: SUCCESS${NC}"
    echo "$GET_RESPONSE" | jq '.' 2>/dev/null || echo "$GET_RESPONSE"
else
    echo -e "${RED}✗ GetTopicInfo: FAILED${NC}"
fi
echo ""

# Test 3: ListTopics
echo -e "${YELLOW}[3/5] Testing ListTopics${NC}"
LIST_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto topic_management.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"pattern\": \"test-*\",
        \"include_internal\": false,
        \"correlation_id\": \"${LIST_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/ListTopics)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ ListTopics: SUCCESS${NC}"
    echo "$LIST_RESPONSE" | jq '.' 2>/dev/null || echo "$LIST_RESPONSE"
else
    echo -e "${RED}✗ ListTopics: FAILED${NC}"
fi
echo ""

# Test 4: UpdateTopicConfig
echo -e "${YELLOW}[4/5] Testing UpdateTopicConfig${NC}"
UPDATE_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto topic_management.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"topic_name\": \"${TEST_TOPIC}\",
        \"configs\": {
            \"retention.ms\": \"2592000000\",
            \"max.message.bytes\": \"10485760\"
        },
        \"reason\": \"Update retention for testing\",
        \"user_id\": \"${USER_ID_B64}\",
        \"correlation_id\": \"${UPDATE_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/UpdateTopicConfig)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ UpdateTopicConfig: SUCCESS${NC}"
    echo "$UPDATE_RESPONSE" | jq '.' 2>/dev/null || echo "$UPDATE_RESPONSE"
else
    echo -e "${RED}✗ UpdateTopicConfig: FAILED${NC}"
fi
echo ""

# Test 5: DeleteTopic
echo -e "${YELLOW}[5/5] Testing DeleteTopic${NC}"
DELETE_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto topic_management.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"topic_name\": \"${TEST_TOPIC}\",
        \"force\": false,
        \"reason\": \"Cleanup test topic\",
        \"user_id\": \"${USER_ID_B64}\",
        \"correlation_id\": \"${DELETE_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/DeleteTopic)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ DeleteTopic: SUCCESS${NC}"
    echo "$DELETE_RESPONSE" | jq '.' 2>/dev/null || echo "$DELETE_RESPONSE"
else
    echo -e "${RED}✗ DeleteTopic: FAILED${NC}"
fi
echo ""

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Topic Management Service Tests Complete${NC}"
echo -e "${GREEN}========================================${NC}"

