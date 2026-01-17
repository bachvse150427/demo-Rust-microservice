#!/bin/bash

# WebSocket Load Test for Service-01 Gateway
# Target: 10K-50K concurrent connections, P95 message latency <50ms

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo "=========================================="
echo "Service-01 Gateway - WebSocket Load Test"
echo "=========================================="
echo ""

# Configuration
GATEWAY_WS_URL="${GATEWAY_WS_URL:-ws://localhost:8090}"
MAX_CONNECTIONS="${MAX_CONNECTIONS:-50000}"
STEP_SIZE="${STEP_SIZE:-1000}"
SAMPLE_SIZE="${SAMPLE_SIZE:-100}"
PAYLOAD_SIZE="${PAYLOAD_SIZE:-1024}"
RESULTS_DIR="results"

# Create results directory
mkdir -p "$RESULTS_DIR"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
RESULT_FILE="$RESULTS_DIR/websocket-load-test-$TIMESTAMP.txt"

echo "Configuration:"
echo "  WebSocket URL: $GATEWAY_WS_URL"
echo "  Max Connections: $MAX_CONNECTIONS"
echo "  Step Size: $STEP_SIZE"
echo "  Sample Size: $SAMPLE_SIZE"
echo "  Payload Size: $PAYLOAD_SIZE bytes"
echo ""

# Check if websocket-bench is installed
if ! command -v websocket-bench &> /dev/null; then
    echo -e "${RED}Error: websocket-bench is not installed${NC}"
    echo "Install with: npm install -g websocket-bench"
    exit 1
fi

# Check if Gateway WebSocket is running
echo "Checking Gateway WebSocket health..."
if ! nc -z localhost 8090 2>/dev/null; then
    echo -e "${RED}Error: Gateway WebSocket is not running on port 8090${NC}"
    echo "Start Gateway with: cd usc-22-rust-services/service-01-gateway && cargo run --release"
    exit 1
fi
echo -e "${GREEN}✓ Gateway WebSocket is listening${NC}"
echo ""

# Test 1: Baseline (1K connections)
echo "=========================================="
echo "Test 1: Baseline (1K connections)"
echo "=========================================="
websocket-bench \
    --concurrent 1000 \
    --sample-size "$SAMPLE_SIZE" \
    --step-size 100 \
    --payload-padding "$PAYLOAD_SIZE" \
    "$GATEWAY_WS_URL" \
    | tee "$RESULTS_DIR/websocket-baseline-$TIMESTAMP.txt"
echo ""

# Test 2: Medium Load (5K connections)
echo "=========================================="
echo "Test 2: Medium Load (5K connections)"
echo "=========================================="
websocket-bench \
    --concurrent 5000 \
    --sample-size "$SAMPLE_SIZE" \
    --step-size 500 \
    --payload-padding "$PAYLOAD_SIZE" \
    "$GATEWAY_WS_URL" \
    | tee "$RESULTS_DIR/websocket-medium-$TIMESTAMP.txt"
echo ""

# Test 3: Target Load (10K connections)
echo "=========================================="
echo "Test 3: Target Load (10K connections)"
echo "=========================================="
websocket-bench \
    --concurrent 10000 \
    --sample-size "$SAMPLE_SIZE" \
    --step-size "$STEP_SIZE" \
    --payload-padding "$PAYLOAD_SIZE" \
    "$GATEWAY_WS_URL" \
    | tee "$RESULTS_DIR/websocket-target-$TIMESTAMP.txt"
echo ""

# Test 4: High Load (25K connections)
echo "=========================================="
echo "Test 4: High Load (25K connections)"
echo "=========================================="
websocket-bench \
    --concurrent 25000 \
    --sample-size "$SAMPLE_SIZE" \
    --step-size "$STEP_SIZE" \
    --payload-padding "$PAYLOAD_SIZE" \
    "$GATEWAY_WS_URL" \
    | tee "$RESULTS_DIR/websocket-high-$TIMESTAMP.txt"
echo ""

# Test 5: Stress Test (50K connections)
echo "=========================================="
echo "Test 5: Stress Test (50K connections)"
echo "=========================================="
websocket-bench \
    --concurrent "$MAX_CONNECTIONS" \
    --sample-size "$SAMPLE_SIZE" \
    --step-size "$STEP_SIZE" \
    --payload-padding "$PAYLOAD_SIZE" \
    "$GATEWAY_WS_URL" \
    | tee "$RESULT_FILE"
echo ""

# Custom WebSocket test with Node.js (for more detailed metrics)
echo "=========================================="
echo "Test 6: Custom Metrics Test"
echo "=========================================="

cat > /tmp/ws-test.js << 'EOF'
const WebSocket = require('ws');

const CONNECTIONS = parseInt(process.env.CONNECTIONS || '1000');
const MESSAGE_COUNT = parseInt(process.env.MESSAGE_COUNT || '100');
const MESSAGE_SIZE = parseInt(process.env.MESSAGE_SIZE || '1024');

const connections = [];
const latencies = [];
let connectedCount = 0;
let messagesSent = 0;
let messagesReceived = 0;

console.log(`Starting WebSocket test: ${CONNECTIONS} connections, ${MESSAGE_COUNT} messages each`);

// Create connections
for (let i = 0; i < CONNECTIONS; i++) {
    const ws = new WebSocket('ws://localhost:8090');
    
    ws.on('open', () => {
        connectedCount++;
        if (connectedCount === CONNECTIONS) {
            console.log(`All ${CONNECTIONS} connections established`);
            startSendingMessages();
        }
    });
    
    ws.on('message', (data) => {
        const msg = JSON.parse(data);
        if (msg.timestamp) {
            const latency = Date.now() - msg.timestamp;
            latencies.push(latency);
        }
        messagesReceived++;
        
        if (messagesReceived === CONNECTIONS * MESSAGE_COUNT) {
            printResults();
            closeConnections();
        }
    });
    
    ws.on('error', (err) => {
        console.error(`Connection error: ${err.message}`);
    });
    
    connections.push(ws);
}

function startSendingMessages() {
    console.log('Sending messages...');
    const payload = 'x'.repeat(MESSAGE_SIZE);
    
    connections.forEach((ws, i) => {
        for (let j = 0; j < MESSAGE_COUNT; j++) {
            const msg = {
                type: 'text',
                payload: payload,
                timestamp: Date.now(),
                connection: i,
                message: j
            };
            ws.send(JSON.stringify(msg));
            messagesSent++;
        }
    });
    
    console.log(`Sent ${messagesSent} messages`);
}

function printResults() {
    latencies.sort((a, b) => a - b);
    
    const p50 = latencies[Math.floor(latencies.length * 0.50)];
    const p95 = latencies[Math.floor(latencies.length * 0.95)];
    const p99 = latencies[Math.floor(latencies.length * 0.99)];
    const avg = latencies.reduce((a, b) => a + b, 0) / latencies.length;
    const min = latencies[0];
    const max = latencies[latencies.length - 1];
    
    console.log('\n========================================');
    console.log('Results:');
    console.log('========================================');
    console.log(`Connections: ${CONNECTIONS}`);
    console.log(`Messages Sent: ${messagesSent}`);
    console.log(`Messages Received: ${messagesReceived}`);
    console.log(`Success Rate: ${(messagesReceived / messagesSent * 100).toFixed(2)}%`);
    console.log('');
    console.log('Latency:');
    console.log(`  Min: ${min}ms`);
    console.log(`  Avg: ${avg.toFixed(2)}ms`);
    console.log(`  P50: ${p50}ms`);
    console.log(`  P95: ${p95}ms`);
    console.log(`  P99: ${p99}ms`);
    console.log(`  Max: ${max}ms`);
    console.log('');
    
    // Validate targets
    if (p95 < 50) {
        console.log('\x1b[32m✓ P95 latency < 50ms (PASS)\x1b[0m');
    } else {
        console.log('\x1b[33m⚠ P95 latency >= 50ms (WARNING)\x1b[0m');
    }
    
    if (messagesReceived / messagesSent > 0.95) {
        console.log('\x1b[32m✓ Success rate > 95% (PASS)\x1b[0m');
    } else {
        console.log('\x1b[31m✗ Success rate <= 95% (FAIL)\x1b[0m');
    }
}

function closeConnections() {
    connections.forEach(ws => ws.close());
    process.exit(0);
}

// Timeout after 60 seconds
setTimeout(() => {
    console.error('Test timeout after 60 seconds');
    closeConnections();
}, 60000);
EOF

# Run custom test if Node.js is available
if command -v node &> /dev/null; then
    echo "Running custom metrics test (1K connections)..."
    CONNECTIONS=1000 MESSAGE_COUNT=100 MESSAGE_SIZE="$PAYLOAD_SIZE" node /tmp/ws-test.js
    echo ""
else
    echo "Node.js not found, skipping custom metrics test"
    echo "Install with: brew install node"
    echo ""
fi

# Analyze results
echo "=========================================="
echo "Results Analysis"
echo "=========================================="
echo ""
echo "All test results saved to: $RESULTS_DIR/"
echo ""
echo "Summary:"
echo "  - Baseline (1K): $RESULTS_DIR/websocket-baseline-$TIMESTAMP.txt"
echo "  - Medium (5K): $RESULTS_DIR/websocket-medium-$TIMESTAMP.txt"
echo "  - Target (10K): $RESULTS_DIR/websocket-target-$TIMESTAMP.txt"
echo "  - High (25K): $RESULTS_DIR/websocket-high-$TIMESTAMP.txt"
echo "  - Stress (50K): $RESULT_FILE"
echo ""

# Check memory usage
echo "Gateway Memory Usage:"
ps aux | grep service-01-gateway | grep -v grep | awk '{print "  RSS: " $6/1024 " MB, VSZ: " $5/1024 " MB"}'
echo ""

echo "=========================================="
echo "Load Test Complete"
echo "=========================================="
echo ""
echo "Next steps:"
echo "  1. Review results in $RESULTS_DIR/"
echo "  2. Check Prometheus metrics for detailed analysis"
echo "  3. Run CPU/memory profiling if needed"
echo ""
