#!/bin/bash

# Memory Profiling for Service-01 Gateway
# Identifies memory allocations and potential leaks

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo "=========================================="
echo "Service-01 Gateway - Memory Profiling"
echo "=========================================="
echo ""

# Configuration
GATEWAY_DIR="${GATEWAY_DIR:-../../../usc-22-rust-services/service-01-gateway}"
DURATION="${DURATION:-60}"
RESULTS_DIR="results"

# Create results directory
mkdir -p "$RESULTS_DIR"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
MASSIF_FILE="$RESULTS_DIR/memory-profile-$TIMESTAMP.massif"
REPORT_FILE="$RESULTS_DIR/memory-profile-$TIMESTAMP.txt"

echo "Configuration:"
echo "  Gateway Directory: $GATEWAY_DIR"
echo "  Profile Duration: ${DURATION}s"
echo "  Output: $MASSIF_FILE"
echo ""

# Check if valgrind is installed
if ! command -v valgrind &> /dev/null; then
    echo -e "${YELLOW}Warning: valgrind is not installed${NC}"
    echo "Install with: brew install valgrind (macOS) or apt-get install valgrind (Linux)"
    echo ""
    echo "Using alternative: cargo-instruments (macOS only)"
    
    if [[ "$OSTYPE" == "darwin"* ]]; then
        if ! command -v cargo-instruments &> /dev/null; then
            echo -e "${RED}Error: cargo-instruments is not installed${NC}"
            echo "Install with: cargo install cargo-instruments"
            exit 1
        fi
        
        # Navigate to Gateway directory
        cd "$GATEWAY_DIR"
        
        echo "Building Gateway in release mode..."
        cargo build --release
        echo ""
        
        echo "Starting memory profiling with Instruments (${DURATION}s)..."
        cargo instruments \
            --release \
            --bin service-01-gateway \
            --template Allocations \
            --time-limit "$DURATION" \
            --output "../../k8s/docker/load-testing/$RESULTS_DIR/memory-profile-$TIMESTAMP.trace"
        
        echo ""
        echo "=========================================="
        echo "Memory Profiling Complete"
        echo "=========================================="
        echo ""
        echo "Trace saved to: $RESULTS_DIR/memory-profile-$TIMESTAMP.trace"
        echo ""
        echo "View trace:"
        echo "  open $RESULTS_DIR/memory-profile-$TIMESTAMP.trace"
        echo ""
        exit 0
    else
        echo -e "${RED}Error: No memory profiling tool available${NC}"
        exit 1
    fi
fi

# Navigate to Gateway directory
cd "$GATEWAY_DIR"

echo "Building Gateway in release mode with debug symbols..."
CARGO_PROFILE_RELEASE_DEBUG=true cargo build --release
echo ""

echo "Starting memory profiling with valgrind (${DURATION}s)..."
echo "This will be slow - Gateway runs under valgrind overhead"
echo ""

# Run valgrind with massif
timeout "$DURATION" valgrind \
    --tool=massif \
    --massif-out-file="../../k8s/docker/load-testing/$MASSIF_FILE" \
    --time-unit=ms \
    --detailed-freq=1 \
    --max-snapshots=100 \
    --threshold=0.1 \
    ./target/release/service-01-gateway \
    || true  # Ignore timeout exit code

echo ""
echo "Generating report..."
ms_print "../../k8s/docker/load-testing/$MASSIF_FILE" > "../../k8s/docker/load-testing/$REPORT_FILE"

echo ""
echo "=========================================="
echo "Memory Profiling Complete"
echo "=========================================="
echo ""
echo "Massif data: $MASSIF_FILE"
echo "Report: $REPORT_FILE"
echo ""
echo "View report:"
echo "  cat $REPORT_FILE | less"
echo ""
echo "Key metrics to check:"
echo "  - Peak memory usage"
echo "  - Memory growth over time"
echo "  - Allocation hotspots"
echo "  - Potential memory leaks"
echo ""
echo "Analyze allocations:"
grep -A 20 "peak" "../../k8s/docker/load-testing/$REPORT_FILE" || true
echo ""
