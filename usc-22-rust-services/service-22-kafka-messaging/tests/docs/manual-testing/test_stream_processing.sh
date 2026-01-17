#!/bin/bash
# Test Stream Processing Service gRPC endpoints
# Service: StreamProcessingService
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
SERVICE="usc.kafka.v1.StreamProcessingService"
PROCESSOR_NAME="test-processor-$(date +%s)"
PROCESSOR_ID=""
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SERVICE_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
DEFAULT_PROTO_DIR="${SERVICE_ROOT}/proto"
PROTO_DIR="${PROTO_DIR:-${DEFAULT_PROTO_DIR}}"

if [ ! -d "${PROTO_DIR}" ]; then
    echo -e "${RED}Error: Proto directory not found: ${PROTO_DIR}${NC}"
    exit 1
fi

# UUID v7 generator for processor/user/correlation identifiers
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
REQUEST_PROCESSOR_ID_B64=$(generate_uuid_v7_base64)
CREATE_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
STATUS_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
LIST_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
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
echo -e "${GREEN}Testing Stream Processing Service${NC}"
echo -e "${GREEN}Endpoint: ${GRPC_ENDPOINT}${NC}"
echo -e "${GREEN}Processor Name: ${PROCESSOR_NAME}${NC}"
echo -e "${GREEN}Processor ID (base64): ${REQUEST_PROCESSOR_ID_B64}${NC}"
echo -e "${GREEN}User ID (base64): ${USER_ID_B64}${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""

# Test 1: CreateStreamProcessor
echo -e "${YELLOW}[1/4] Testing CreateStreamProcessor${NC}"
CREATE_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto stream_processing.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"processor_name\": \"${PROCESSOR_NAME}\",
        \"description\": \"Test stream processor for integration testing\",
        \"input_topic\": \"test-input-topic\",
        \"output_topic\": \"test-output-topic\",
        \"processor_type\": \"transform\",
        \"processor_config\": \"{\\\"transformation\\\":\\\"uppercase\\\"}\",
        \"owner_service\": \"service-22-test\",
        \"parameters\": {
            \"batch_size\": \"100\",
            \"timeout_ms\": \"5000\"
        },
        \"parallelism\": 2,
        \"state_store\": \"redis\",
        \"processor_id\": \"${REQUEST_PROCESSOR_ID_B64}\",
        \"user_id\": \"${USER_ID_B64}\",
        \"correlation_id\": \"${CREATE_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/CreateStreamProcessor)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ CreateStreamProcessor: SUCCESS${NC}"
    echo "$CREATE_RESPONSE" | jq '.' 2>/dev/null || echo "$CREATE_RESPONSE"
    PROCESSOR_ID=$(echo "$CREATE_RESPONSE" | jq -r '.processorId' 2>/dev/null || echo "")
    echo -e "${GREEN}Created Processor ID: ${PROCESSOR_ID}${NC}"
else
    echo -e "${RED}✗ CreateStreamProcessor: FAILED${NC}"
fi
echo ""

# Test 2: GetStreamProcessorStatus
if [ -n "$PROCESSOR_ID" ]; then
    echo -e "${YELLOW}[2/4] Testing GetStreamProcessorStatus${NC}"
    STATUS_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto stream_processing.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
        -d "{
            \"processor_id\": \"${PROCESSOR_ID}\",
            \"include_metrics\": true,
            \"include_logs\": true,
            \"correlation_id\": \"${STATUS_CORRELATION_ID_B64}\"
        }" \
        ${GRPC_ENDPOINT} \
        ${SERVICE}/GetStreamProcessorStatus)

    if [ $? -eq 0 ]; then
        echo -e "${GREEN}✓ GetStreamProcessorStatus: SUCCESS${NC}"
        echo "$STATUS_RESPONSE" | jq '.' 2>/dev/null || echo "$STATUS_RESPONSE"
    else
        echo -e "${RED}✗ GetStreamProcessorStatus: FAILED${NC}"
    fi
else
    echo -e "${YELLOW}[2/4] Skipping GetStreamProcessorStatus (no processor_id)${NC}"
fi
echo ""

# Test 3: ListStreamProcessors
echo -e "${YELLOW}[3/4] Testing ListStreamProcessors${NC}"
LIST_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto stream_processing.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"pattern\": \"test-*\",
        \"owner_service\": \"service-22-test\",
        \"include_inactive\": false,
        \"correlation_id\": \"${LIST_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/ListStreamProcessors)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ ListStreamProcessors: SUCCESS${NC}"
    echo "$LIST_RESPONSE" | jq '.' 2>/dev/null || echo "$LIST_RESPONSE"
else
    echo -e "${RED}✗ ListStreamProcessors: FAILED${NC}"
fi
echo ""

# Test 4: DeleteStreamProcessor
if [ -n "$PROCESSOR_ID" ]; then
    echo -e "${YELLOW}[4/4] Testing DeleteStreamProcessor${NC}"
    DELETE_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto stream_processing.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
        -d "{
            \"processor_id\": \"${PROCESSOR_ID}\",
            \"force\": false,
            \"reason\": \"Cleanup test processor\",
            \"user_id\": \"${USER_ID_B64}\",
            \"correlation_id\": \"${DELETE_CORRELATION_ID_B64}\"
        }" \
        ${GRPC_ENDPOINT} \
        ${SERVICE}/DeleteStreamProcessor)

    if [ $? -eq 0 ]; then
        echo -e "${GREEN}✓ DeleteStreamProcessor: SUCCESS${NC}"
        echo "$DELETE_RESPONSE" | jq '.' 2>/dev/null || echo "$DELETE_RESPONSE"
    else
        echo -e "${RED}✗ DeleteStreamProcessor: FAILED${NC}"
    fi
else
    echo -e "${YELLOW}[4/4] Skipping DeleteStreamProcessor (no processor_id)${NC}"
fi
echo ""

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Stream Processing Service Tests Complete${NC}"
echo -e "${GREEN}========================================${NC}"

