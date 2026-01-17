# Load Testing for Service-01 Gateway

This directory contains load testing scripts and configurations for Service-01 Gateway.

## Prerequisites

### Install Load Testing Tools

```bash
# 1. ghz - gRPC load testing tool
brew install ghz  # macOS
# or
go install github.com/bojand/ghz/cmd/ghz@latest

# 2. websocket-bench - WebSocket load testing
npm install -g websocket-bench

# 3. cargo-flamegraph - CPU profiling
cargo install flamegraph

# 4. valgrind - Memory profiling (macOS)
brew install valgrind
```

## Load Testing Scenarios

### Scenario 1: gRPC Proxy Load Test (10K concurrent)

**Target**: 10K requests/second, P95 <100ms, P99 <200ms

```bash
# Run load test
./grpc-load-test.sh

# Expected output:
# - Total requests: 100,000
# - Concurrent connections: 100
# - Duration: ~10 seconds
# - P95 latency: <100ms
# - P99 latency: <200ms
# - Success rate: >99%
```

### Scenario 2: WebSocket Load Test (10K-50K connections)

**Target**: 50K concurrent connections, P95 message latency <50ms

```bash
# Run load test
./websocket-load-test.sh

# Expected output:
# - Concurrent connections: 10K → 50K (incremental)
# - Message latency P95: <50ms
# - Connection success rate: >95%
# - Memory per connection: <10KB
```

### Scenario 3: CPU Profiling

**Target**: Identify CPU hotspots

```bash
# Run CPU profiling
./cpu-profile.sh

# Output: flamegraph.svg
# Open in browser to analyze CPU usage
```

### Scenario 4: Memory Profiling

**Target**: Identify memory leaks and allocations

```bash
# Run memory profiling
./memory-profile.sh

# Output: massif.out
# Analyze with: ms_print massif.out
```

## Test Infrastructure

### Start Backend Services

```bash
# Start all required services
docker compose -f k8s/docker/docker-compose.yml up -d \
  scylladb-node1 \
  redis \
  kafka \
  service-02-auth \
  service-03-user \
  service-09-social

# Wait for services to be ready
sleep 30

# Verify services are healthy
docker compose -f k8s/docker/docker-compose.yml ps
```

### Start Gateway

```bash
# Build and start Gateway
cd usc-22-rust-services/service-01-gateway
cargo build --release

# Run Gateway
RUST_LOG=info ./target/release/service-01-gateway
```

## Load Test Scripts

All scripts are in this directory:
- `grpc-load-test.sh` - gRPC proxy load testing
- `websocket-load-test.sh` - WebSocket load testing
- `cpu-profile.sh` - CPU profiling with flamegraph
- `memory-profile.sh` - Memory profiling with valgrind
- `analyze-results.sh` - Analyze and compare results

## Metrics Collection

### Prometheus Queries

```promql
# Request rate
rate(grpc_server_handled_total{job="usc-rust-services",instance=~"service-01-gateway:.*"}[1m])

# P95 latency
histogram_quantile(0.95, rate(grpc_server_handling_seconds_bucket{job="usc-rust-services",instance=~"service-01-gateway:.*"}[1m]))

# P99 latency
histogram_quantile(0.99, rate(grpc_server_handling_seconds_bucket{job="usc-rust-services",instance=~"service-01-gateway:.*"}[1m]))

# Error rate
rate(grpc_server_handled_total{job="usc-rust-services",instance=~"service-01-gateway:.*",grpc_code!="OK"}[1m])
/ rate(grpc_server_handled_total{job="usc-rust-services",instance=~"service-01-gateway:.*"}[1m])

# WebSocket connections
websocket_active_connections{job="usc-rust-services",instance=~"service-01-gateway:.*"}

# Cache hit rate
rate(cache_hits_total{job="usc-rust-services",instance=~"service-01-gateway:.*"}[1m])
/ rate(cache_requests_total{job="usc-rust-services",instance=~"service-01-gateway:.*"}[1m])
```

## Results Analysis

### Expected Results

**gRPC Proxy**:
- ✅ Throughput: ≥10K req/s
- ✅ P95 Latency: <100ms
- ✅ P99 Latency: <200ms
- ✅ Error Rate: <1%
- ✅ Cache Hit Rate: >80%

**WebSocket**:
- ✅ Concurrent Connections: 10K-50K
- ✅ Message Latency P95: <50ms
- ✅ Connection Success Rate: >95%
- ✅ Memory per Connection: <10KB

### Actual Results

Results will be saved to:
- `results/grpc-load-test-{timestamp}.json`
- `results/websocket-load-test-{timestamp}.json`
- `results/cpu-profile-{timestamp}.svg`
- `results/memory-profile-{timestamp}.txt`

## Troubleshooting

### Issue: Connection Refused

```bash
# Check if Gateway is running
curl http://localhost:8001/health

# Check if backend services are running
docker compose -f k8s/docker/docker-compose.yml ps
```

### Issue: High Latency

```bash
# Check CPU usage
top -pid $(pgrep service-01-gateway)

# Check memory usage
ps aux | grep service-01-gateway

# Check connection pool
# Look for "connection pool exhausted" in logs
```

### Issue: Out of Memory

```bash
# Check memory limits
docker stats service-01-gateway

# Increase memory limit in docker-compose.yml
mem_limit: 4g
```

## Continuous Load Testing

### Run Nightly Load Tests

```bash
# Add to cron (run every night at 2 AM)
0 2 * * * cd /path/to/project && ./k8s/docker/load-testing/run-all-tests.sh
```

### CI/CD Integration

```yaml
# .github/workflows/load-test.yml
name: Load Test
on:
  schedule:
    - cron: '0 2 * * *'  # Every night at 2 AM
  workflow_dispatch:

jobs:
  load-test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      - name: Start services
        run: docker compose -f k8s/docker/docker-compose.yml up -d
      - name: Run load tests
        run: ./k8s/docker/load-testing/run-all-tests.sh
      - name: Upload results
        uses: actions/upload-artifact@v3
        with:
          name: load-test-results
          path: k8s/docker/load-testing/results/
```

## References

- [ghz Documentation](https://ghz.sh/)
- [websocket-bench](https://github.com/M6Web/websocket-bench)
- [cargo-flamegraph](https://github.com/flamegraph-rs/flamegraph)
- [Prometheus Queries](https://prometheus.io/docs/prometheus/latest/querying/basics/)
