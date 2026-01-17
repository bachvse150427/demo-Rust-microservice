#!/bin/bash

# Run All Load Tests for Service-01 Gateway
# Comprehensive load testing suite

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo "=========================================="
echo "Service-01 Gateway - Complete Load Test Suite"
echo "=========================================="
echo ""

TIMESTAMP=$(date +%Y%m%d_%H%M%S)
RESULTS_DIR="results"
SUMMARY_FILE="$RESULTS_DIR/test-summary-$TIMESTAMP.txt"

mkdir -p "$RESULTS_DIR"

# Start summary
cat > "$SUMMARY_FILE" << EOF
Service-01 Gateway - Load Test Summary
Date: $(date)
========================================

EOF

# Function to log to summary
log_summary() {
    echo "$1" | tee -a "$SUMMARY_FILE"
}

# Function to run test with error handling
run_test() {
    local test_name="$1"
    local test_script="$2"
    
    echo ""
    echo -e "${BLUE}=========================================="
    echo -e "Running: $test_name"
    echo -e "==========================================${NC}"
    echo ""
    
    log_summary ""
    log_summary "Test: $test_name"
    log_summary "Started: $(date)"
    
    if bash "$test_script"; then
        log_summary "Status: ✓ PASSED"
        echo -e "${GREEN}✓ $test_name completed successfully${NC}"
    else
        log_summary "Status: ✗ FAILED"
        echo -e "${RED}✗ $test_name failed${NC}"
    fi
    
    log_summary "Completed: $(date)"
    log_summary "---"
}

# Check prerequisites
echo "Checking prerequisites..."
echo ""

# Check if Gateway is running
if ! curl -s http://localhost:8001/health > /dev/null 2>&1; then
    echo -e "${YELLOW}Warning: Gateway is not running${NC}"
    echo "Starting Gateway..."
    
    cd ../../../usc-22-rust-services/service-01-gateway
    cargo build --release
    
    # Start Gateway in background
    RUST_LOG=info ./target/release/service-01-gateway &
    GATEWAY_PID=$!
    
    echo "Gateway PID: $GATEWAY_PID"
    echo "Waiting for Gateway to start..."
    sleep 10
    
    cd - > /dev/null
else
    echo -e "${GREEN}✓ Gateway is running${NC}"
    GATEWAY_PID=""
fi

# Check if backend services are running
echo "Checking backend services..."
if ! docker compose -f k8s/docker/docker-compose.yml ps | grep -q "service-02-auth"; then
    echo -e "${YELLOW}Warning: Backend services not running${NC}"
    echo "Starting backend services..."
    
    docker compose -f k8s/docker/docker-compose.yml up -d \
        scylladb-node1 \
        redis \
        kafka \
        service-02-auth \
        service-03-user
    
    echo "Waiting for services to be ready..."
    sleep 30
else
    echo -e "${GREEN}✓ Backend services are running${NC}"
fi

echo ""
log_summary "Prerequisites: ✓ Complete"
log_summary ""

# Test 1: gRPC Load Test
run_test "gRPC Load Test" "./grpc-load-test.sh"

# Test 2: WebSocket Load Test
run_test "WebSocket Load Test" "./websocket-load-test.sh"

# Test 3: CPU Profiling (optional - requires sudo on macOS)
if [ "$SKIP_PROFILING" != "true" ]; then
    echo ""
    echo -e "${YELLOW}CPU profiling requires sudo on macOS${NC}"
    read -p "Run CPU profiling? (y/N) " -n 1 -r
    echo
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        run_test "CPU Profiling" "./cpu-profile.sh"
    else
        log_summary ""
        log_summary "Test: CPU Profiling"
        log_summary "Status: ⊘ SKIPPED"
        log_summary "---"
    fi
else
    log_summary ""
    log_summary "Test: CPU Profiling"
    log_summary "Status: ⊘ SKIPPED (SKIP_PROFILING=true)"
    log_summary "---"
fi

# Test 4: Memory Profiling (optional)
if [ "$SKIP_PROFILING" != "true" ]; then
    echo ""
    read -p "Run memory profiling? (y/N) " -n 1 -r
    echo
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        run_test "Memory Profiling" "./memory-profile.sh"
    else
        log_summary ""
        log_summary "Test: Memory Profiling"
        log_summary "Status: ⊘ SKIPPED"
        log_summary "---"
    fi
else
    log_summary ""
    log_summary "Test: Memory Profiling"
    log_summary "Status: ⊘ SKIPPED (SKIP_PROFILING=true)"
    log_summary "---"
fi

# Cleanup
if [ -n "$GATEWAY_PID" ]; then
    echo ""
    echo "Stopping Gateway (PID: $GATEWAY_PID)..."
    kill $GATEWAY_PID || true
fi

# Final summary
echo ""
echo "=========================================="
echo "Load Test Suite Complete"
echo "=========================================="
echo ""

log_summary ""
log_summary "=========================================="
log_summary "Test Suite Complete"
log_summary "=========================================="

# Display summary
cat "$SUMMARY_FILE"

echo ""
echo "Full summary saved to: $SUMMARY_FILE"
echo ""
echo "Results directory: $RESULTS_DIR/"
echo ""
echo "Next steps:"
echo "  1. Review test results in $RESULTS_DIR/"
echo "  2. Check Prometheus metrics: http://localhost:9091"
echo "  3. Analyze flamegraphs (if generated)"
echo "  4. Compare with previous test runs"
echo ""
