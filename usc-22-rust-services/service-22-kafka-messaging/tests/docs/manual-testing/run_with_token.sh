#!/bin/bash
# Wrapper script to run test scripts with auto-generated token
# Usage: ./run_with_token.sh test_topic_management.sh

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [ $# -eq 0 ]; then
    echo "Usage: $0 <test_script.sh>"
    echo ""
    echo "Examples:"
    echo "  $0 test_topic_management.sh"
    echo "  $0 test_consumer_group_management.sh"
    echo "  $0 test_all.sh"
    exit 1
fi

TEST_SCRIPT="$1"

if [ ! -f "${SCRIPT_DIR}/${TEST_SCRIPT}" ]; then
    echo "Error: Test script not found: ${TEST_SCRIPT}"
    exit 1
fi

# Generate token (use temp file to avoid subshell issues)
echo "Generating authentication token..."

TOKEN_FILE=$(mktemp)
trap "rm -f ${TOKEN_FILE}" EXIT

# Run token generation and save to file
bash "${SCRIPT_DIR}/generate_opaque_token.sh" > "${TOKEN_FILE}" 2>&1

OPAQUE_TOKEN=$(cat "${TOKEN_FILE}")

if [ -z "$OPAQUE_TOKEN" ] || [ ${#OPAQUE_TOKEN} -ne 36 ]; then
    echo "Error: Failed to generate token"
    echo "Output: $(cat ${TOKEN_FILE})"
    exit 1
fi

echo "Token generated: ${OPAQUE_TOKEN:0:8}..."
echo "Running test: ${TEST_SCRIPT}"
echo ""

# Export token and run test
export OPAQUE_TOKEN
bash "${SCRIPT_DIR}/${TEST_SCRIPT}"
