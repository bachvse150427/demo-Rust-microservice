#!/bin/bash

# gRPC Load Test for Service-01 Gateway
# Target: 10K requests/second, P95 <100ms, P99 <200ms

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo "=========================================="
echo "Service-01 Gateway - gRPC Load Test"
echo "=========================================="
echo ""

# Configuration
GATEWAY_HOST="${GATEWAY_HOST:-localhost:8001}"
TOTAL_REQUESTS="${TOTAL_REQUESTS:-100000}"
CONCURRENT="${CONCURRENT:-100}"
DURATION="${DURATION:-60s}"
PROTO_FILE="${PROTO_FILE:-../../../shared/proto/gateway.proto}"
RESULTS_DIR="results"

# Create results directory
mkdir -p "$RESULTS_DIR"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
RESULT_FILE="$RESULTS_DIR/grpc-load-test-$TIMESTAMP.json"

echo "Configuration:"
echo "  Gateway: $GATEWAY_HOST"
echo "  Total Requests: $TOTAL_REQUESTS"
echo "  Concurrent: $CONCURRENT"
echo "  Duration: $DURATION"
echo "  Proto File: $PROTO_FILE"
echo ""

# Check if ghz is installed
if ! command -v ghz &> /dev/null; then
    echo -e "${RED}Error: ghz is not installed${NC}"
    echo "Install with: brew install ghz (macOS) or go install github.com/bojand/ghz/cmd/ghz@latest"
    exit 1
fi

# Check if Gateway is running
echo "Checking Gateway health..."
if ! curl -s http://localhost:8001/health > /dev/null 2>&1; then
    echo -e "${RED}Error: Gateway is not running on http://localhost:8001${NC}"
    echo "Start Gateway with: cd usc-22-rust-services/service-01-gateway && cargo run --release"
    exit 1
fi
echo -e "${GREEN}✓ Gateway is healthy${NC}"
echo ""

# Test 1: Warm-up (1000 requests)
echo "=========================================="
echo "Test 1: Warm-up (1000 requests)"
echo "=========================================="
ghz --insecure \
    --proto "$PROTO_FILE" \
    --call gateway.Gateway/ProxyRequest \
    -d '{
        "service_name": "service-02-auth",
        "method_name": "GetUser",
        "request_data": "",
        "metadata": {},
        "correlation_id": "load-test-warmup",
        "request_id": "warmup-1"
    }' \
    -n 1000 \
    -c 10 \
    "$GATEWAY_HOST"
echo ""

# Test 2: Baseline (10K requests, 50 concurrent)
echo "=========================================="
echo "Test 2: Baseline (10K requests, 50 concurrent)"
echo "=========================================="
ghz --insecure \
    --proto "$PROTO_FILE" \
    --call gateway.Gateway/ProxyRequest \
    -d '{
        "service_name": "service-02-auth",
        "method_name": "GetUser",
        "request_data": "",
        "metadata": {},
        "correlation_id": "load-test-baseline",
        "request_id": "baseline-{{.RequestNumber}}"
    }' \
    -n 10000 \
    -c 50 \
    -o "$RESULTS_DIR/grpc-baseline-$TIMESTAMP.json" \
    "$GATEWAY_HOST"
echo ""

# Test 3: Target Load (100K requests, 100 concurrent)
echo "=========================================="
echo "Test 3: Target Load (100K requests, 100 concurrent)"
echo "=========================================="
ghz --insecure \
    --proto "$PROTO_FILE" \
    --call gateway.Gateway/ProxyRequest \
    -d '{
        "service_name": "service-02-auth",
        "method_name": "GetUser",
        "request_data": "",
        "metadata": {},
        "correlation_id": "load-test-target",
        "request_id": "target-{{.RequestNumber}}"
    }' \
    -n "$TOTAL_REQUESTS" \
    -c "$CONCURRENT" \
    -o "$RESULT_FILE" \
    "$GATEWAY_HOST"
echo ""

# Test 4: Stress Test (200 concurrent)
echo "=========================================="
echo "Test 4: Stress Test (200 concurrent)"
echo "=========================================="
ghz --insecure \
    --proto "$PROTO_FILE" \
    --call gateway.Gateway/ProxyRequest \
    -d '{
        "service_name": "service-02-auth",
        "method_name": "GetUser",
        "request_data": "",
        "metadata": {},
        "correlation_id": "load-test-stress",
        "request_id": "stress-{{.RequestNumber}}"
    }' \
    -n 50000 \
    -c 200 \
    -o "$RESULTS_DIR/grpc-stress-$TIMESTAMP.json" \
    "$GATEWAY_HOST"
echo ""

# Test 5: Duration Test (60 seconds)
echo "=========================================="
echo "Test 5: Duration Test (60 seconds)"
echo "=========================================="
ghz --insecure \
    --proto "$PROTO_FILE" \
    --call gateway.Gateway/ProxyRequest \
    -d '{
        "service_name": "service-02-auth",
        "method_name": "GetUser",
        "request_data": "",
        "metadata": {},
        "correlation_id": "load-test-duration",
        "request_id": "duration-{{.RequestNumber}}"
    }' \
    -z "$DURATION" \
    -c "$CONCURRENT" \
    -o "$RESULTS_DIR/grpc-duration-$TIMESTAMP.json" \
    "$GATEWAY_HOST"
echo ""

# Analyze results
echo "=========================================="
echo "Results Analysis"
echo "=========================================="

# Extract key metrics from main result file
if [ -f "$RESULT_FILE" ]; then
    echo "Main Test Results (100K requests, 100 concurrent):"
    echo ""
    
    # Parse JSON results (requires jq)
    if command -v jq &> /dev/null; then
        TOTAL=$(jq -r '.count' "$RESULT_FILE")
        RPS=$(jq -r '.rps' "$RESULT_FILE")
        AVG=$(jq -r '.average' "$RESULT_FILE")
        P50=$(jq -r '.latencies."50"' "$RESULT_FILE")
        P95=$(jq -r '.latencies."95"' "$RESULT_FILE")
        P99=$(jq -r '.latencies."99"' "$RESULT_FILE")
        FASTEST=$(jq -r '.fastest' "$RESULT_FILE")
        SLOWEST=$(jq -r '.slowest' "$RESULT_FILE")
        SUCCESS=$(jq -r '.statusCodeDistribution.OK // 0' "$RESULT_FILE")
        
        echo "  Total Requests: $TOTAL"
        echo "  Requests/sec: $RPS"
        echo "  Average Latency: $AVG"
        echo "  P50 Latency: $P50"
        echo "  P95 Latency: $P95"
        echo "  P99 Latency: $P99"
        echo "  Fastest: $FASTEST"
        echo "  Slowest: $SLOWEST"
        echo "  Success Rate: $(echo "scale=2; $SUCCESS * 100 / $TOTAL" | bc)%"
        echo ""
        
        # Check if targets are met
        echo "Target Validation:"
        
        # RPS target: 10K
        if (( $(echo "$RPS >= 10000" | bc -l) )); then
            echo -e "  ${GREEN}✓ RPS: $RPS >= 10,000 (PASS)${NC}"
        else
            echo -e "  ${RED}✗ RPS: $RPS < 10,000 (FAIL)${NC}"
        fi
        
        # P95 target: <100ms
        P95_MS=$(echo "$P95" | sed 's/ms//' | sed 's/s/*1000/' | bc)
        if (( $(echo "$P95_MS < 100" | bc -l) )); then
            echo -e "  ${GREEN}✓ P95: $P95 < 100ms (PASS)${NC}"
        else
            echo -e "  ${YELLOW}⚠ P95: $P95 >= 100ms (WARNING)${NC}"
        fi
        
        # P99 target: <200ms
        P99_MS=$(echo "$P99" | sed 's/ms//' | sed 's/s/*1000/' | bc)
        if (( $(echo "$P99_MS < 200" | bc -l) )); then
            echo -e "  ${GREEN}✓ P99: $P99 < 200ms (PASS)${NC}"
        else
            echo -e "  ${YELLOW}⚠ P99: $P99 >= 200ms (WARNING)${NC}"
        fi
        
        # Success rate target: >99%
        SUCCESS_RATE=$(echo "scale=2; $SUCCESS * 100 / $TOTAL" | bc)
        if (( $(echo "$SUCCESS_RATE > 99" | bc -l) )); then
            echo -e "  ${GREEN}✓ Success Rate: ${SUCCESS_RATE}% > 99% (PASS)${NC}"
        else
            echo -e "  ${RED}✗ Success Rate: ${SUCCESS_RATE}% <= 99% (FAIL)${NC}"
        fi
    else
        echo "Install jq to see detailed analysis: brew install jq"
        echo "Raw results saved to: $RESULT_FILE"
    fi
else
    echo -e "${RED}Error: Result file not found${NC}"
fi

echo ""
echo "=========================================="
echo "Load Test Complete"
echo "=========================================="
echo "Results saved to: $RESULTS_DIR/"
echo ""
echo "View detailed results:"
echo "  cat $RESULT_FILE | jq"
echo ""
echo "Compare with previous runs:"
echo "  ./analyze-results.sh"
echo ""
