#!/bin/bash
# Test Consumer Group Management Service gRPC endpoints
# Service: ConsumerGroupManagementService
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
SERVICE="usc.kafka.v1.ConsumerGroupManagementService"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SERVICE_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
DEFAULT_PROTO_DIR="${SERVICE_ROOT}/proto"
PROTO_DIR="${PROTO_DIR:-${DEFAULT_PROTO_DIR}}"

if [ ! -d "${PROTO_DIR}" ]; then
    echo -e "${RED}Error: Proto directory not found: ${PROTO_DIR}${NC}"
    exit 1
fi

# Generate UUID v7 bytes (base64 encoded). grpcurl expects bytes fields as base64.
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
uuid_int |= 0x2 << 62  # UUID variant 1 (10xx)
uuid_int |= rand_b & ((1 << 62) - 1)

uuid_bytes = uuid_int.to_bytes(16, 'big')
print(base64.b64encode(uuid_bytes).decode())
PY
}

GROUP_ID_B64=$(generate_uuid_v7_base64)
USER_ID_B64=$(generate_uuid_v7_base64)
CREATE_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
INFO_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
LIST_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
RESET_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
DELETE_CORRELATION_ID_B64=$(generate_uuid_v7_base64)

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
echo -e "${GREEN}Testing Consumer Group Management Service${NC}"
echo -e "${GREEN}Endpoint: ${GRPC_ENDPOINT}${NC}"
echo -e "${GREEN}Group ID (base64): ${GROUP_ID_B64}${NC}"
echo -e "${GREEN}User ID (base64): ${USER_ID_B64}${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""

# Test 1: CreateConsumerGroup
echo -e "${YELLOW}[1/5] Testing CreateConsumerGroup${NC}"
CREATE_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto consumer_group_management.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"group_id\": \"${GROUP_ID_B64}\",
        \"description\": \"Test consumer group for integration testing\",
        \"owner_service\": \"service-22-test\",
        \"topics\": [\"test-topic-1\", \"test-topic-2\"],
        \"configs\": {
            \"session.timeout.ms\": \"30000\",
            \"max.poll.interval.ms\": \"300000\"
        },
        \"max_members\": 10,
            \"protocol_type\": \"consumer\",
            \"user_id\": \"${USER_ID_B64}\",
            \"correlation_id\": \"${CREATE_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/CreateConsumerGroup)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ CreateConsumerGroup: SUCCESS${NC}"
    echo "$CREATE_RESPONSE" | jq '.' 2>/dev/null || echo "$CREATE_RESPONSE"
else
    echo -e "${RED}✗ CreateConsumerGroup: FAILED${NC}"
fi
echo ""

# Test 2: GetConsumerGroupInfo
echo -e "${YELLOW}[2/5] Testing GetConsumerGroupInfo${NC}"
INFO_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto consumer_group_management.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"group_id\": \"${GROUP_ID_B64}\",
        \"include_members\": true,
        \"include_offsets\": true,
        \"include_metrics\": true,
        \"correlation_id\": \"${INFO_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/GetConsumerGroupInfo)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ GetConsumerGroupInfo: SUCCESS${NC}"
    echo "$INFO_RESPONSE" | jq '.' 2>/dev/null || echo "$INFO_RESPONSE"
else
    echo -e "${RED}✗ GetConsumerGroupInfo: FAILED${NC}"
fi
echo ""

# Test 3: ListConsumerGroups
echo -e "${YELLOW}[3/5] Testing ListConsumerGroups${NC}"
LIST_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto consumer_group_management.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"pattern\": \"test-*\",
        \"include_internal\": false,
        \"correlation_id\": \"${LIST_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/ListConsumerGroups)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ ListConsumerGroups: SUCCESS${NC}"
    echo "$LIST_RESPONSE" | jq '.' 2>/dev/null || echo "$LIST_RESPONSE"
    
    TOTAL_COUNT=$(echo "$LIST_RESPONSE" | jq -r '.total_count' 2>/dev/null || echo "N/A")
    echo -e "${GREEN}Total Groups: ${TOTAL_COUNT}${NC}"
else
    echo -e "${RED}✗ ListConsumerGroups: FAILED${NC}"
fi
echo ""

# Test 4: ResetConsumerGroupOffset
echo -e "${YELLOW}[4/5] Testing ResetConsumerGroupOffset${NC}"
RESET_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto consumer_group_management.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"group_id\": \"${GROUP_ID_B64}\",
        \"topic\": \"test-topic-1\",
        \"partition\": 0,
        \"offset\": 0,
        \"strategy\": \"earliest\",
        \"reason\": \"Reset for testing\",
        \"user_id\": \"${USER_ID_B64}\",
        \"correlation_id\": \"${RESET_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/ResetConsumerGroupOffset)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ ResetConsumerGroupOffset: SUCCESS${NC}"
    echo "$RESET_RESPONSE" | jq '.' 2>/dev/null || echo "$RESET_RESPONSE"
else
    echo -e "${RED}✗ ResetConsumerGroupOffset: FAILED${NC}"
fi
echo ""

# Test 5: DeleteConsumerGroup
echo -e "${YELLOW}[5/5] Testing DeleteConsumerGroup${NC}"
DELETE_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto consumer_group_management.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"group_id\": \"${GROUP_ID_B64}\",
        \"force\": false,
        \"reason\": \"Cleanup test group\",
        \"user_id\": \"${USER_ID_B64}\",
        \"correlation_id\": \"${DELETE_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/DeleteConsumerGroup)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ DeleteConsumerGroup: SUCCESS${NC}"
    echo "$DELETE_RESPONSE" | jq '.' 2>/dev/null || echo "$DELETE_RESPONSE"
else
    echo -e "${RED}✗ DeleteConsumerGroup: FAILED${NC}"
fi
echo ""

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Consumer Group Management Service Tests Complete${NC}"
echo -e "${GREEN}========================================${NC}"

