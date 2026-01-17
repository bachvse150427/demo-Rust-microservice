#!/bin/bash

# Analyze Load Test Results
# Compare multiple test runs and generate insights

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo "=========================================="
echo "Load Test Results Analysis"
echo "=========================================="
echo ""

RESULTS_DIR="results"

# Check if results directory exists
if [ ! -d "$RESULTS_DIR" ]; then
    echo -e "${RED}Error: Results directory not found${NC}"
    echo "Run load tests first: ./run-all-tests.sh"
    exit 1
fi

# Count test runs
GRPC_TESTS=$(ls -1 "$RESULTS_DIR"/grpc-load-test-*.json 2>/dev/null | wc -l | tr -d ' ')
WS_TESTS=$(ls -1 "$RESULTS_DIR"/websocket-load-test-*.txt 2>/dev/null | wc -l | tr -d ' ')
CPU_PROFILES=$(ls -1 "$RESULTS_DIR"/cpu-profile-*.svg 2>/dev/null | wc -l | tr -d ' ')
MEM_PROFILES=$(ls -1 "$RESULTS_DIR"/memory-profile-*.txt 2>/dev/null | wc -l | tr -d ' ')

echo "Test Results Found:"
echo "  gRPC Load Tests: $GRPC_TESTS"
echo "  WebSocket Load Tests: $WS_TESTS"
echo "  CPU Profiles: $CPU_PROFILES"
echo "  Memory Profiles: $MEM_PROFILES"
echo ""

if [ "$GRPC_TESTS" -eq 0 ] && [ "$WS_TESTS" -eq 0 ]; then
    echo -e "${RED}No test results found${NC}"
    exit 1
fi

# Analyze gRPC results
if [ "$GRPC_TESTS" -gt 0 ]; then
    echo "=========================================="
    echo "gRPC Load Test Analysis"
    echo "=========================================="
    echo ""
    
    if command -v jq &> /dev/null; then
        echo "Latest gRPC Test Results:"
        echo ""
        
        LATEST_GRPC=$(ls -t "$RESULTS_DIR"/grpc-load-test-*.json | head -1)
        
        echo "File: $(basename "$LATEST_GRPC")"
        echo ""
        
        # Extract metrics
        TOTAL=$(jq -r '.count' "$LATEST_GRPC")
        RPS=$(jq -r '.rps' "$LATEST_GRPC")
        AVG=$(jq -r '.average' "$LATEST_GRPC")
        P50=$(jq -r '.latencies."50"' "$LATEST_GRPC")
        P95=$(jq -r '.latencies."95"' "$LATEST_GRPC")
        P99=$(jq -r '.latencies."99"' "$LATEST_GRPC")
        SUCCESS=$(jq -r '.statusCodeDistribution.OK // 0' "$LATEST_GRPC")
        
        echo "Metrics:"
        echo "  Total Requests: $TOTAL"
        echo "  Requests/sec: $RPS"
        echo "  Average Latency: $AVG"
        echo "  P50 Latency: $P50"
        echo "  P95 Latency: $P95"
        echo "  P99 Latency: $P99"
        echo "  Success Rate: $(echo "scale=2; $SUCCESS * 100 / $TOTAL" | bc)%"
        echo ""
        
        # Target validation
        echo "Target Validation:"
        
        # RPS >= 10K
        if (( $(echo "$RPS >= 10000" | bc -l) )); then
            echo -e "  ${GREEN}✓ RPS: $RPS >= 10,000${NC}"
        else
            echo -e "  ${RED}✗ RPS: $RPS < 10,000${NC}"
        fi
        
        # P95 < 100ms
        P95_MS=$(echo "$P95" | sed 's/ms//' | sed 's/s/*1000/' | bc 2>/dev/null || echo "0")
        if (( $(echo "$P95_MS < 100" | bc -l 2>/dev/null || echo "0") )); then
            echo -e "  ${GREEN}✓ P95: $P95 < 100ms${NC}"
        else
            echo -e "  ${YELLOW}⚠ P95: $P95 >= 100ms${NC}"
        fi
        
        # P99 < 200ms
        P99_MS=$(echo "$P99" | sed 's/ms//' | sed 's/s/*1000/' | bc 2>/dev/null || echo "0")
        if (( $(echo "$P99_MS < 200" | bc -l 2>/dev/null || echo "0") )); then
            echo -e "  ${GREEN}✓ P99: $P99 < 200ms${NC}"
        else
            echo -e "  ${YELLOW}⚠ P99: $P99 >= 200ms${NC}"
        fi
        
        # Success rate > 99%
        SUCCESS_RATE=$(echo "scale=2; $SUCCESS * 100 / $TOTAL" | bc)
        if (( $(echo "$SUCCESS_RATE > 99" | bc -l) )); then
            echo -e "  ${GREEN}✓ Success Rate: ${SUCCESS_RATE}% > 99%${NC}"
        else
            echo -e "  ${RED}✗ Success Rate: ${SUCCESS_RATE}% <= 99%${NC}"
        fi
        
        echo ""
        
        # Compare with previous runs if available
        if [ "$GRPC_TESTS" -gt 1 ]; then
            echo "Comparison with Previous Run:"
            echo ""
            
            PREV_GRPC=$(ls -t "$RESULTS_DIR"/grpc-load-test-*.json | head -2 | tail -1)
            
            PREV_RPS=$(jq -r '.rps' "$PREV_GRPC")
            PREV_P95=$(jq -r '.latencies."95"' "$PREV_GRPC")
            PREV_P99=$(jq -r '.latencies."99"' "$PREV_GRPC")
            
            RPS_DIFF=$(echo "scale=2; ($RPS - $PREV_RPS) / $PREV_RPS * 100" | bc)
            
            echo "  RPS: $PREV_RPS → $RPS (${RPS_DIFF}%)"
            echo "  P95: $PREV_P95 → $P95"
            echo "  P99: $PREV_P99 → $P99"
            echo ""
        fi
    else
        echo "Install jq for detailed analysis: brew install jq"
        echo ""
        echo "Available gRPC test results:"
        ls -lh "$RESULTS_DIR"/grpc-load-test-*.json
        echo ""
    fi
fi

# Analyze WebSocket results
if [ "$WS_TESTS" -gt 0 ]; then
    echo "=========================================="
    echo "WebSocket Load Test Analysis"
    echo "=========================================="
    echo ""
    
    LATEST_WS=$(ls -t "$RESULTS_DIR"/websocket-load-test-*.txt | head -1)
    
    echo "Latest WebSocket Test: $(basename "$LATEST_WS")"
    echo ""
    
    # Extract key metrics (basic text parsing)
    if grep -q "Connections:" "$LATEST_WS"; then
        echo "Summary:"
        grep -E "(Connections:|Messages|Success Rate|Latency)" "$LATEST_WS" | head -20
        echo ""
    else
        echo "View full results:"
        echo "  cat $LATEST_WS"
        echo ""
    fi
fi

# CPU Profile analysis
if [ "$CPU_PROFILES" -gt 0 ]; then
    echo "=========================================="
    echo "CPU Profile Analysis"
    echo "=========================================="
    echo ""
    
    LATEST_CPU=$(ls -t "$RESULTS_DIR"/cpu-profile-*.svg | head -1)
    
    echo "Latest CPU Profile: $(basename "$LATEST_CPU")"
    echo ""
    echo "View flamegraph:"
    echo "  open $LATEST_CPU  # macOS"
    echo "  xdg-open $LATEST_CPU  # Linux"
    echo ""
    echo "Look for:"
    echo "  - Wide bars = High CPU usage"
    echo "  - Tall stacks = Deep call chains"
    echo "  - Focus on application code"
    echo ""
fi

# Memory Profile analysis
if [ "$MEM_PROFILES" -gt 0 ]; then
    echo "=========================================="
    echo "Memory Profile Analysis"
    echo "=========================================="
    echo ""
    
    LATEST_MEM=$(ls -t "$RESULTS_DIR"/memory-profile-*.txt | head -1)
    
    echo "Latest Memory Profile: $(basename "$LATEST_MEM")"
    echo ""
    
    if [ -f "$LATEST_MEM" ]; then
        echo "Peak Memory Usage:"
        grep -A 10 "peak" "$LATEST_MEM" | head -15
        echo ""
    fi
    
    echo "View full report:"
    echo "  cat $LATEST_MEM | less"
    echo ""
fi

# Recommendations
echo "=========================================="
echo "Recommendations"
echo "=========================================="
echo ""

if [ "$GRPC_TESTS" -gt 0 ] && command -v jq &> /dev/null; then
    LATEST_GRPC=$(ls -t "$RESULTS_DIR"/grpc-load-test-*.json | head -1)
    RPS=$(jq -r '.rps' "$LATEST_GRPC")
    P95=$(jq -r '.latencies."95"' "$LATEST_GRPC")
    
    if (( $(echo "$RPS < 10000" | bc -l) )); then
        echo "⚠ RPS below target (10K):"
        echo "  - Increase connection pool size"
        echo "  - Enable request batching"
        echo "  - Check backend service capacity"
        echo ""
    fi
    
    P95_MS=$(echo "$P95" | sed 's/ms//' | sed 's/s/*1000/' | bc 2>/dev/null || echo "0")
    if (( $(echo "$P95_MS >= 100" | bc -l 2>/dev/null || echo "0") )); then
        echo "⚠ P95 latency above target (100ms):"
        echo "  - Optimize cache serialization (use bincode)"
        echo "  - Review circuit breaker configuration"
        echo "  - Check backend service latency"
        echo ""
    fi
fi

echo "General recommendations:"
echo "  1. Run tests multiple times for consistency"
echo "  2. Monitor Prometheus metrics during tests"
echo "  3. Compare results before/after optimizations"
echo "  4. Profile under realistic load conditions"
echo ""

echo "=========================================="
echo "Analysis Complete"
echo "=========================================="
echo ""
