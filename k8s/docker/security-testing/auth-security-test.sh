#!/bin/bash

# Authentication Security Tests for Service-01 Gateway
# Tests: Token validation, authentication bypass, brute force protection

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo "=========================================="
echo "Service-01 Gateway - Authentication Security Tests"
echo "=========================================="
echo ""

# Configuration
GATEWAY_URL="${GATEWAY_URL:-http://localhost:8001}"
RESULTS_DIR="results"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
RESULT_FILE="$RESULTS_DIR/auth-security-test-$TIMESTAMP.txt"

# Create results directory
mkdir -p "$RESULTS_DIR"

# Test counters
TOTAL_TESTS=0
PASSED_TESTS=0
FAILED_TESTS=0

# Function to log results
log_result() {
    local test_name="$1"
    local expected="$2"
    local actual="$3"
    local status="$4"
    
    TOTAL_TESTS=$((TOTAL_TESTS + 1))
    
    if [ "$status" = "PASS" ]; then
        PASSED_TESTS=$((PASSED_TESTS + 1))
        echo -e "${GREEN}✓ PASS${NC}: $test_name" | tee -a "$RESULT_FILE"
    else
        FAILED_TESTS=$((FAILED_TESTS + 1))
        echo -e "${RED}✗ FAIL${NC}: $test_name" | tee -a "$RESULT_FILE"
    fi
    
    echo "  Expected: $expected" | tee -a "$RESULT_FILE"
    echo "  Actual: $actual" | tee -a "$RESULT_FILE"
    echo "" | tee -a "$RESULT_FILE"
}

# Start test report
cat > "$RESULT_FILE" << EOF
Service-01 Gateway - Authentication Security Test Report
Date: $(date)
Gateway URL: $GATEWAY_URL
========================================

EOF

echo "Starting authentication security tests..."
echo ""

# Check if Gateway is running
echo "Checking Gateway health..."
if ! curl -s "$GATEWAY_URL/health" > /dev/null 2>&1; then
    echo -e "${RED}Error: Gateway is not running on $GATEWAY_URL${NC}"
    echo "Start Gateway with: cd usc-22-rust-services/service-01-gateway && cargo run --release"
    exit 1
fi
echo -e "${GREEN}✓ Gateway is healthy${NC}"
echo ""

# Test 1: Request without authentication token
echo "=========================================="
echo "Test 1: Request Without Authentication Token"
echo "=========================================="

RESPONSE=$(curl -s -w "\n%{http_code}" "$GATEWAY_URL/api/v1/proxy" \
    -H "Content-Type: application/json" \
    -d '{"service_name":"service-02-auth","method_name":"GetUser"}' 2>&1)

HTTP_CODE=$(echo "$RESPONSE" | tail -1)

if [ "$HTTP_CODE" = "401" ] || [ "$HTTP_CODE" = "403" ]; then
    log_result "Request without token" "401/403 Unauthenticated" "HTTP $HTTP_CODE" "PASS"
else
    log_result "Request without token" "401/403 Unauthenticated" "HTTP $HTTP_CODE" "FAIL"
fi

# Test 2: Request with invalid token
echo "=========================================="
echo "Test 2: Request With Invalid Token"
echo "=========================================="

RESPONSE=$(curl -s -w "\n%{http_code}" "$GATEWAY_URL/api/v1/proxy" \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer invalid_token_12345" \
    -d '{"service_name":"service-02-auth","method_name":"GetUser"}' 2>&1)

HTTP_CODE=$(echo "$RESPONSE" | tail -1)

if [ "$HTTP_CODE" = "401" ] || [ "$HTTP_CODE" = "403" ]; then
    log_result "Request with invalid token" "401/403 Unauthenticated" "HTTP $HTTP_CODE" "PASS"
else
    log_result "Request with invalid token" "401/403 Unauthenticated" "HTTP $HTTP_CODE" "FAIL"
fi

# Test 3: Request with malformed token
echo "=========================================="
echo "Test 3: Request With Malformed Token"
echo "=========================================="

RESPONSE=$(curl -s -w "\n%{http_code}" "$GATEWAY_URL/api/v1/proxy" \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer %%%invalid%%%token%%%" \
    -d '{"service_name":"service-02-auth","method_name":"GetUser"}' 2>&1)

HTTP_CODE=$(echo "$RESPONSE" | tail -1)

if [ "$HTTP_CODE" = "401" ] || [ "$HTTP_CODE" = "400" ]; then
    log_result "Request with malformed token" "401/400 Bad Request" "HTTP $HTTP_CODE" "PASS"
else
    log_result "Request with malformed token" "401/400 Bad Request" "HTTP $HTTP_CODE" "FAIL"
fi

# Test 4: Request with expired token (simulated)
echo "=========================================="
echo "Test 4: Request With Expired Token"
echo "=========================================="

# Generate an expired token (this is a simulation - actual implementation needed)
EXPIRED_TOKEN="eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkpvaG4gRG9lIiwiZXhwIjoxNTE2MjM5MDIyfQ.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c"

RESPONSE=$(curl -s -w "\n%{http_code}" "$GATEWAY_URL/api/v1/proxy" \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer $EXPIRED_TOKEN" \
    -d '{"service_name":"service-02-auth","method_name":"GetUser"}' 2>&1)

HTTP_CODE=$(echo "$RESPONSE" | tail -1)

if [ "$HTTP_CODE" = "401" ]; then
    log_result "Request with expired token" "401 Unauthenticated" "HTTP $HTTP_CODE" "PASS"
else
    log_result "Request with expired token" "401 Unauthenticated" "HTTP $HTTP_CODE" "FAIL"
fi

# Test 5: Token tampering detection
echo "=========================================="
echo "Test 5: Token Tampering Detection"
echo "=========================================="

# Tampered token (modified signature)
TAMPERED_TOKEN="eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkpvaG4gRG9lIiwiaWF0IjoxNTE2MjM5MDIyfQ.TAMPERED_SIGNATURE"

RESPONSE=$(curl -s -w "\n%{http_code}" "$GATEWAY_URL/api/v1/proxy" \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer $TAMPERED_TOKEN" \
    -d '{"service_name":"service-02-auth","method_name":"GetUser"}' 2>&1)

HTTP_CODE=$(echo "$RESPONSE" | tail -1)

if [ "$HTTP_CODE" = "401" ]; then
    log_result "Token tampering detection" "401 Unauthenticated" "HTTP $HTTP_CODE" "PASS"
else
    log_result "Token tampering detection" "401 Unauthenticated" "HTTP $HTTP_CODE" "FAIL"
fi

# Test 6: Brute force protection
echo "=========================================="
echo "Test 6: Brute Force Protection"
echo "=========================================="

echo "Sending 20 failed authentication attempts..."
RATE_LIMITED=false

for i in {1..20}; do
    RESPONSE=$(curl -s -w "\n%{http_code}" "$GATEWAY_URL/api/v1/proxy" \
        -H "Content-Type: application/json" \
        -H "Authorization: Bearer brute_force_attempt_$i" \
        -d '{"service_name":"service-02-auth","method_name":"GetUser"}' 2>&1)
    
    HTTP_CODE=$(echo "$RESPONSE" | tail -1)
    
    if [ "$HTTP_CODE" = "429" ]; then
        RATE_LIMITED=true
        echo "Rate limited after $i attempts"
        break
    fi
    
    sleep 0.1
done

if [ "$RATE_LIMITED" = true ]; then
    log_result "Brute force protection" "429 Rate Limited" "Rate limited after attempts" "PASS"
else
    log_result "Brute force protection" "429 Rate Limited" "No rate limiting" "FAIL"
fi

# Test 7: Authorization header case sensitivity
echo "=========================================="
echo "Test 7: Authorization Header Case Sensitivity"
echo "=========================================="

RESPONSE=$(curl -s -w "\n%{http_code}" "$GATEWAY_URL/api/v1/proxy" \
    -H "Content-Type: application/json" \
    -H "authorization: bearer invalid_token" \
    -d '{"service_name":"service-02-auth","method_name":"GetUser"}' 2>&1)

HTTP_CODE=$(echo "$RESPONSE" | tail -1)

if [ "$HTTP_CODE" = "401" ] || [ "$HTTP_CODE" = "403" ]; then
    log_result "Authorization header case sensitivity" "401/403 Unauthenticated" "HTTP $HTTP_CODE" "PASS"
else
    log_result "Authorization header case sensitivity" "401/403 Unauthenticated" "HTTP $HTTP_CODE" "FAIL"
fi

# Test 8: Multiple authorization headers
echo "=========================================="
echo "Test 8: Multiple Authorization Headers"
echo "=========================================="

RESPONSE=$(curl -s -w "\n%{http_code}" "$GATEWAY_URL/api/v1/proxy" \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer token1" \
    -H "Authorization: Bearer token2" \
    -d '{"service_name":"service-02-auth","method_name":"GetUser"}' 2>&1)

HTTP_CODE=$(echo "$RESPONSE" | tail -1)

if [ "$HTTP_CODE" = "401" ] || [ "$HTTP_CODE" = "400" ]; then
    log_result "Multiple authorization headers" "401/400 Bad Request" "HTTP $HTTP_CODE" "PASS"
else
    log_result "Multiple authorization headers" "401/400 Bad Request" "HTTP $HTTP_CODE" "FAIL"
fi

# Test 9: Token in query parameter (should not work)
echo "=========================================="
echo "Test 9: Token In Query Parameter"
echo "=========================================="

RESPONSE=$(curl -s -w "\n%{http_code}" "$GATEWAY_URL/api/v1/proxy?token=invalid_token" \
    -H "Content-Type: application/json" \
    -d '{"service_name":"service-02-auth","method_name":"GetUser"}' 2>&1)

HTTP_CODE=$(echo "$RESPONSE" | tail -1)

if [ "$HTTP_CODE" = "401" ] || [ "$HTTP_CODE" = "403" ]; then
    log_result "Token in query parameter" "401/403 Unauthenticated" "HTTP $HTTP_CODE" "PASS"
else
    log_result "Token in query parameter" "401/403 Unauthenticated" "HTTP $HTTP_CODE" "FAIL"
fi

# Test 10: Empty authorization header
echo "=========================================="
echo "Test 10: Empty Authorization Header"
echo "=========================================="

RESPONSE=$(curl -s -w "\n%{http_code}" "$GATEWAY_URL/api/v1/proxy" \
    -H "Content-Type: application/json" \
    -H "Authorization: " \
    -d '{"service_name":"service-02-auth","method_name":"GetUser"}' 2>&1)

HTTP_CODE=$(echo "$RESPONSE" | tail -1)

if [ "$HTTP_CODE" = "401" ] || [ "$HTTP_CODE" = "400" ]; then
    log_result "Empty authorization header" "401/400 Bad Request" "HTTP $HTTP_CODE" "PASS"
else
    log_result "Empty authorization header" "401/400 Bad Request" "HTTP $HTTP_CODE" "FAIL"
fi

# Summary
echo ""
echo "=========================================="
echo "Test Summary"
echo "=========================================="
echo "Total Tests: $TOTAL_TESTS" | tee -a "$RESULT_FILE"
echo -e "${GREEN}Passed: $PASSED_TESTS${NC}" | tee -a "$RESULT_FILE"
echo -e "${RED}Failed: $FAILED_TESTS${NC}" | tee -a "$RESULT_FILE"
echo ""

SUCCESS_RATE=$(echo "scale=2; $PASSED_TESTS * 100 / $TOTAL_TESTS" | bc)
echo "Success Rate: ${SUCCESS_RATE}%" | tee -a "$RESULT_FILE"
echo ""

# Pass/Fail determination
if [ "$FAILED_TESTS" -eq 0 ]; then
    echo -e "${GREEN}✓ All authentication security tests passed!${NC}" | tee -a "$RESULT_FILE"
    EXIT_CODE=0
else
    echo -e "${RED}✗ Some authentication security tests failed!${NC}" | tee -a "$RESULT_FILE"
    EXIT_CODE=1
fi

echo ""
echo "Results saved to: $RESULT_FILE"
echo ""

# Recommendations
echo "=========================================="
echo "Recommendations"
echo "=========================================="

if [ "$FAILED_TESTS" -gt 0 ]; then
    echo "⚠️ Authentication security issues found:" | tee -a "$RESULT_FILE"
    echo ""
    
    if grep -q "FAIL.*without token" "$RESULT_FILE"; then
        echo "  - Implement token validation for all requests" | tee -a "$RESULT_FILE"
    fi
    
    if grep -q "FAIL.*invalid token" "$RESULT_FILE"; then
        echo "  - Implement proper token validation logic" | tee -a "$RESULT_FILE"
    fi
    
    if grep -q "FAIL.*Brute force" "$RESULT_FILE"; then
        echo "  - Implement rate limiting for failed authentication attempts" | tee -a "$RESULT_FILE"
    fi
    
    echo "" | tee -a "$RESULT_FILE"
    echo "See SERVICE_01_SECURITY_AUDIT.md for detailed recommendations" | tee -a "$RESULT_FILE"
else
    echo "✓ Authentication security is properly implemented" | tee -a "$RESULT_FILE"
    echo "✓ All authentication bypass attempts were blocked" | tee -a "$RESULT_FILE"
    echo "✓ Brute force protection is working" | tee -a "$RESULT_FILE"
fi

echo ""
echo "=========================================="
echo "Authentication Security Test Complete"
echo "=========================================="
echo ""

exit $EXIT_CODE
