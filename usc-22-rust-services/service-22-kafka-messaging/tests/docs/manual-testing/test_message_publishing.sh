#!/bin/bash
# Test Message Publishing Service gRPC endpoints
# Service: MessagePublishingService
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
SERVICE="usc.kafka.v1.MessagePublishingService"
TEST_TOPIC="${TEST_TOPIC:-test-publish-$(date +%s)}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SERVICE_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
DEFAULT_PROTO_DIR="${SERVICE_ROOT}/proto"
PROTO_DIR="${PROTO_DIR:-${DEFAULT_PROTO_DIR}}"

if [ ! -d "${PROTO_DIR}" ]; then
    echo -e "${RED}Error: Proto directory not found: ${PROTO_DIR}${NC}"
    exit 1
fi

# Generate UUID v7 bytes (base64 encoded) for correlations/user ids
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
PUBLISH_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
JSON_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
HEADERS_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
HEADERS_SCHEMA_ID_B64=$(generate_uuid_v7_base64)
BATCH_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
BATCH_MESSAGE1_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
BATCH_MESSAGE2_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
BATCH_MESSAGE3_CORRELATION_ID_B64=$(generate_uuid_v7_base64)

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
echo -e "${GREEN}Testing Message Publishing Service${NC}"
echo -e "${GREEN}Endpoint: ${GRPC_ENDPOINT}${NC}"
echo -e "${GREEN}Test Topic: ${TEST_TOPIC}${NC}"
echo -e "${GREEN}User ID (base64): ${USER_ID_B64}${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""

# Test 1: PublishMessage
echo -e "${YELLOW}[1/4] Testing PublishMessage${NC}"
PUBLISH_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto message_publishing.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"topic\": \"${TEST_TOPIC}\",
        \"key\": \"test-key-1\",
        \"value\": \"SGVsbG8gV29ybGQ=\",
        \"headers\": {
            \"correlation-id\": \"${PUBLISH_CORRELATION_ID_B64}\",
            \"source\": \"test-script\"
        },
        \"correlation_id\": \"${PUBLISH_CORRELATION_ID_B64}\",
        \"source_service\": \"service-22-test\",
        \"user_id\": \"${USER_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/PublishMessage)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ PublishMessage: SUCCESS${NC}"
    echo "$PUBLISH_RESPONSE" | jq '.' 2>/dev/null || echo "$PUBLISH_RESPONSE"
    MESSAGE_ID=$(echo "$PUBLISH_RESPONSE" | jq -r '.messageId' 2>/dev/null || echo "")
    OFFSET=$(echo "$PUBLISH_RESPONSE" | jq -r '.offset' 2>/dev/null || echo "")
    PARTITION=$(echo "$PUBLISH_RESPONSE" | jq -r '.partition' 2>/dev/null || echo "")
    echo -e "${GREEN}Published: message_id=${MESSAGE_ID}, offset=${OFFSET}, partition=${PARTITION}${NC}"
else
    echo -e "${RED}✗ PublishMessage: FAILED${NC}"
fi
echo ""

# Test 2: PublishJSONMessage
echo -e "${YELLOW}[2/4] Testing PublishJSONMessage${NC}"
JSON_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto message_publishing.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"topic\": \"${TEST_TOPIC}\",
        \"key\": \"test-json-key\",
        \"json_data\": \"{\\\"user_id\\\":\\\"123\\\",\\\"action\\\":\\\"login\\\",\\\"timestamp\\\":$(date +%s)000}\",
        \"headers\": {
            \"content-type\": \"application/json\",
            \"event-type\": \"user.login\"
        },
        \"correlation_id\": \"${JSON_CORRELATION_ID_B64}\",
        \"source_service\": \"service-22-test\",
        \"user_id\": \"${USER_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/PublishJSONMessage)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ PublishJSONMessage: SUCCESS${NC}"
    echo "$JSON_RESPONSE" | jq '.' 2>/dev/null || echo "$JSON_RESPONSE"
else
    echo -e "${RED}✗ PublishJSONMessage: FAILED${NC}"
fi
echo ""

# Test 3: PublishWithHeaders
echo -e "${YELLOW}[3/4] Testing PublishWithHeaders${NC}"
HEADERS_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto message_publishing.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"topic\": \"${TEST_TOPIC}\",
        \"key\": \"test-headers-key\",
        \"value\": \"VGVzdCBtZXNzYWdlIHdpdGggaGVhZGVycw==\",
        \"headers\": {
            \"event-type\": \"user.created\",
            \"event-version\": \"1.0\",
            \"schema-id\": \"${HEADERS_SCHEMA_ID_B64}\",
            \"correlation-id\": \"${HEADERS_CORRELATION_ID_B64}\"
        },
        \"correlation_id\": \"${HEADERS_CORRELATION_ID_B64}\",
        \"source_service\": \"service-22-test\",
        \"event_type\": \"user.created\",
        \"event_version\": \"1.0\",
        \"schema_id\": \"${HEADERS_SCHEMA_ID_B64}\",
        \"user_id\": \"${USER_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/PublishWithHeaders)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ PublishWithHeaders: SUCCESS${NC}"
    echo "$HEADERS_RESPONSE" | jq '.' 2>/dev/null || echo "$HEADERS_RESPONSE"
else
    echo -e "${RED}✗ PublishWithHeaders: FAILED${NC}"
fi
echo ""

# Test 4: PublishBatch
echo -e "${YELLOW}[4/4] Testing PublishBatch${NC}"
BATCH_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto message_publishing.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"topic\": \"${TEST_TOPIC}\",
        \"messages\": [
            {
                \"key\": \"batch-key-1\",
                \"value\": \"TWVzc2FnZSAx\",
                \"headers\": {\"batch-id\": \"1\"},
                \"correlation_id\": \"${BATCH_MESSAGE1_CORRELATION_ID_B64}\"
            },
            {
                \"key\": \"batch-key-2\",
                \"value\": \"TWVzc2FnZSAy\",
                \"headers\": {\"batch-id\": \"2\"},
                \"correlation_id\": \"${BATCH_MESSAGE2_CORRELATION_ID_B64}\"
            },
            {
                \"key\": \"batch-key-3\",
                \"value\": \"TWVzc2FnZSAz\",
                \"headers\": {\"batch-id\": \"3\"},
                \"correlation_id\": \"${BATCH_MESSAGE3_CORRELATION_ID_B64}\"
            }
        ],
        \"ordered\": true,
        \"batch_size\": 3,
        \"source_service\": \"service-22-test\",
        \"correlation_id\": \"${BATCH_CORRELATION_ID_B64}\",
        \"user_id\": \"${USER_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/PublishBatch)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ PublishBatch: SUCCESS${NC}"
    echo "$BATCH_RESPONSE" | jq '.' 2>/dev/null || echo "$BATCH_RESPONSE"
    PUBLISHED_COUNT=$(echo "$BATCH_RESPONSE" | jq -r '.publishedCount' 2>/dev/null || echo "")
    FAILED_COUNT=$(echo "$BATCH_RESPONSE" | jq -r '.failedCount' 2>/dev/null || echo "")
    echo -e "${GREEN}Batch Result: published=${PUBLISHED_COUNT}, failed=${FAILED_COUNT}${NC}"
else
    echo -e "${RED}✗ PublishBatch: FAILED${NC}"
fi
echo ""

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Message Publishing Service Tests Complete${NC}"
echo -e "${GREEN}========================================${NC}"

