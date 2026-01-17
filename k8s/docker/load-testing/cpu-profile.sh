#!/bin/bash

# CPU Profiling for Service-01 Gateway
# Generates flamegraph to identify CPU hotspots

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo "=========================================="
echo "Service-01 Gateway - CPU Profiling"
echo "=========================================="
echo ""

# Configuration
GATEWAY_DIR="${GATEWAY_DIR:-../../../usc-22-rust-services/service-01-gateway}"
DURATION="${DURATION:-60}"
RESULTS_DIR="results"

# Create results directory
mkdir -p "$RESULTS_DIR"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
FLAMEGRAPH_FILE="$RESULTS_DIR/cpu-profile-$TIMESTAMP.svg"

echo "Configuration:"
echo "  Gateway Directory: $GATEWAY_DIR"
echo "  Profile Duration: ${DURATION}s"
echo "  Output: $FLAMEGRAPH_FILE"
echo ""

# Check if cargo-flamegraph is installed
if ! command -v cargo-flamegraph &> /dev/null; then
    echo -e "${RED}Error: cargo-flamegraph is not installed${NC}"
    echo "Install with: cargo install flamegraph"
    exit 1
fi

# Check if dtrace is available (macOS)
if [[ "$OSTYPE" == "darwin"* ]]; then
    if ! command -v dtrace &> /dev/null; then
        echo -e "${RED}Error: dtrace is not available${NC}"
        echo "dtrace is required for profiling on macOS"
        exit 1
    fi
    
    # Check if running with sudo (required for dtrace on macOS)
    if [ "$EUID" -ne 0 ]; then
        echo -e "${YELLOW}Warning: CPU profiling on macOS requires sudo${NC}"
        echo "Re-running with sudo..."
        sudo "$0" "$@"
        exit $?
    fi
fi

# Navigate to Gateway directory
cd "$GATEWAY_DIR"

echo "Building Gateway in release mode with debug symbols..."
CARGO_PROFILE_RELEASE_DEBUG=true cargo build --release
echo ""

echo "Starting CPU profiling (${DURATION}s)..."
echo "Gateway will run under profiler - send some load to generate meaningful data"
echo ""

# Run flamegraph
if [[ "$OSTYPE" == "darwin"* ]]; then
    # macOS: Use dtrace
    cargo flamegraph \
        --bin service-01-gateway \
        --output "../../k8s/docker/load-testing/$FLAMEGRAPH_FILE" \
        -- --duration "$DURATION"
else
    # Linux: Use perf
    cargo flamegraph \
        --bin service-01-gateway \
        --output "../../k8s/docker/load-testing/$FLAMEGRAPH_FILE"
fi

echo ""
echo "=========================================="
echo "CPU Profiling Complete"
echo "=========================================="
echo ""
echo "Flamegraph saved to: $FLAMEGRAPH_FILE"
echo ""
echo "View flamegraph:"
echo "  open $FLAMEGRAPH_FILE  # macOS"
echo "  xdg-open $FLAMEGRAPH_FILE  # Linux"
echo ""
echo "Analyze hotspots:"
echo "  - Look for wide bars (high CPU usage)"
echo "  - Look for tall stacks (deep call chains)"
echo "  - Focus on application code (not system/library code)"
echo ""
echo "Common hotspots to check:"
echo "  - Serialization/deserialization (serde, protobuf)"
echo "  - Connection pool operations"
echo "  - Cache operations"
echo "  - Circuit breaker checks"
echo "  - Logging/tracing overhead"
echo ""
