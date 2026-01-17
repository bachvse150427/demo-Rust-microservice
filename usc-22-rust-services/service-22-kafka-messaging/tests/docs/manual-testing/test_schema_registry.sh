#!/bin/bash
# Test Schema Registry Service gRPC endpoints
# Service: SchemaRegistryService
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
SERVICE="usc.kafka.v1.SchemaRegistryService"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SERVICE_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
DEFAULT_PROTO_DIR="${SERVICE_ROOT}/proto"
PROTO_DIR="${PROTO_DIR:-${DEFAULT_PROTO_DIR}}"

if [ ! -d "${PROTO_DIR}" ]; then
    echo -e "${RED}Error: Proto directory not found: ${PROTO_DIR}${NC}"
    exit 1
fi

# UUID v7 generator for schema/user/correlation identifiers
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
SCHEMA_UUID_B64=$(generate_uuid_v7_base64)
REGISTER_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
GET_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
LIST_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
CHECK_CORRELATION_ID_B64=$(generate_uuid_v7_base64)
DELETE_CORRELATION_ID_B64=$(generate_uuid_v7_base64)

# Generate Opaque token for authentication
if [ -z "$OPAQUE_TOKEN" ]; then
    OPAQUE_TOKEN=$(bash "${SCRIPT_DIR}/generate_opaque_token.sh" 2>/dev/null)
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
echo -e "${GREEN}Testing Schema Registry Service${NC}"
echo -e "${GREEN}Endpoint: ${GRPC_ENDPOINT}${NC}"
echo -e "${GREEN}Schema UUID (base64): ${SCHEMA_UUID_B64}${NC}"
echo -e "${GREEN}User ID (base64): ${USER_ID_B64}${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""

# Test 1: RegisterSchema
echo -e "${YELLOW}[1/5] Testing RegisterSchema${NC}"
REGISTER_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto schema_registry.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"subject\": \"user-events-value\",
        \"schema\": \"{\\\"type\\\":\\\"record\\\",\\\"name\\\":\\\"UserEvent\\\",\\\"fields\\\":[{\\\"name\\\":\\\"user_id\\\",\\\"type\\\":\\\"string\\\"},{\\\"name\\\":\\\"action\\\",\\\"type\\\":\\\"string\\\"},{\\\"name\\\":\\\"timestamp\\\",\\\"type\\\":\\\"long\\\"}]}\",
        \"schema_type\": \"AVRO\",
        \"description\": \"User event schema\",
        \"owner_service\": \"service-03-user\",
        \"compatibility_level\": \"BACKWARD\",
        \"schema_uuid\": \"${SCHEMA_UUID_B64}\",
        \"user_id\": \"${USER_ID_B64}\",
        \"correlation_id\": \"${REGISTER_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/RegisterSchema)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ RegisterSchema: SUCCESS${NC}"
    echo "$REGISTER_RESPONSE" | jq '.' 2>/dev/null || echo "$REGISTER_RESPONSE"
    SCHEMA_ID=$(echo "$REGISTER_RESPONSE" | jq -r '.schema_id' 2>/dev/null || echo "")
    VERSION=$(echo "$REGISTER_RESPONSE" | jq -r '.version' 2>/dev/null || echo "")
else
    echo -e "${RED}✗ RegisterSchema: FAILED${NC}"
fi
echo ""

# Test 2: GetSchema
echo -e "${YELLOW}[2/5] Testing GetSchema${NC}"
GET_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto schema_registry.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"subject\": \"user-events-value\",
        \"include_metadata\": true,
        \"correlation_id\": \"${GET_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/GetSchema)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ GetSchema: SUCCESS${NC}"
    echo "$GET_RESPONSE" | jq '.' 2>/dev/null || echo "$GET_RESPONSE"
else
    echo -e "${RED}✗ GetSchema: FAILED${NC}"
fi
echo ""

# Test 3: ListSchemas
echo -e "${YELLOW}[3/5] Testing ListSchemas${NC}"
LIST_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto schema_registry.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"pattern\": \"user-*\",
        \"include_deleted\": false,
        \"correlation_id\": \"${LIST_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/ListSchemas)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ ListSchemas: SUCCESS${NC}"
    echo "$LIST_RESPONSE" | jq '.' 2>/dev/null || echo "$LIST_RESPONSE"
else
    echo -e "${RED}✗ ListSchemas: FAILED${NC}"
fi
echo ""

# Test 4: CheckSchemaCompatibility
echo -e "${YELLOW}[4/5] Testing CheckSchemaCompatibility${NC}"
COMPAT_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto schema_registry.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"subject\": \"user-events-value\",
        \"schema\": \"{\\\"type\\\":\\\"record\\\",\\\"name\\\":\\\"UserEvent\\\",\\\"fields\\\":[{\\\"name\\\":\\\"user_id\\\",\\\"type\\\":\\\"string\\\"},{\\\"name\\\":\\\"action\\\",\\\"type\\\":\\\"string\\\"},{\\\"name\\\":\\\"timestamp\\\",\\\"type\\\":\\\"long\\\"},{\\\"name\\\":\\\"metadata\\\",\\\"type\\\":\\\"string\\\",\\\"default\\\":\\\"\\\"}]}\",
        \"schema_type\": \"AVRO\",
        \"compatibility_level\": \"BACKWARD\",
        \"correlation_id\": \"${CHECK_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/CheckSchemaCompatibility)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ CheckSchemaCompatibility: SUCCESS${NC}"
    echo "$COMPAT_RESPONSE" | jq '.' 2>/dev/null || echo "$COMPAT_RESPONSE"
else
    echo -e "${RED}✗ CheckSchemaCompatibility: FAILED${NC}"
fi
echo ""

# Test 5: DeleteSchema
echo -e "${YELLOW}[5/5] Testing DeleteSchema${NC}"
DELETE_RESPONSE=$(grpcurl -plaintext \
    -import-path "${PROTO_DIR}" \
    -proto schema_registry.proto \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d "{
        \"subject\": \"user-events-value\",
        \"permanent\": false,
        \"reason\": \"Test deletion\",
        \"user_id\": \"${USER_ID_B64}\",
        \"correlation_id\": \"${DELETE_CORRELATION_ID_B64}\"
    }" \
    ${GRPC_ENDPOINT} \
    ${SERVICE}/DeleteSchema)

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ DeleteSchema: SUCCESS${NC}"
    echo "$DELETE_RESPONSE" | jq '.' 2>/dev/null || echo "$DELETE_RESPONSE"
else
    echo -e "${RED}✗ DeleteSchema: FAILED${NC}"
fi
echo ""

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Schema Registry Service Tests Complete${NC}"
echo -e "${GREEN}========================================${NC}"

