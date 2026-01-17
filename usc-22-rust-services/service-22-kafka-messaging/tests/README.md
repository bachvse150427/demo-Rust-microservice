# Service-22 Integration Tests

Quick guide for running integration tests locally and in Docker.

---

## Quick Start

### Local Tests (Fast)
```bash
# Start infrastructure
docker compose -f k8s/docker/docker-compose.yml up -d scylladb-node1 redis kafka

# Run all integration tests
INTEGRATION_TESTS=true cargo test --test integration -- --ignored

# Run specific test
INTEGRATION_TESTS=true cargo test --test integration test_health_check -- --ignored
```

### Docker Tests (Production-like)
```bash
# Full test (builds image + runs tests)
bash tests/run-tests-docker.sh

# Optimized (uses cached image)
bash tests/run-docker-tests-optimized.sh
```

---

## Test Structure

```
tests/
├── integration.rs              # Test entry point
├── integration/
│   ├── grpc/                  # gRPC endpoint tests (51 tests)
│   │   ├── health.rs          # Health check tests
│   │   ├── topic_management.rs
│   │   ├── message_publishing.rs
│   │   ├── message_consumption.rs
│   │   ├── consumer_group_management.rs
│   │   ├── schema_registry.rs
│   │   ├── event_sourcing.rs
│   │   ├── stream_processing.rs
│   │   ├── monitoring.rs
│   │   └── service_communication.rs
│   └── kafka/                 # Kafka integration tests (15 tests)
│       ├── admin.rs
│       ├── producer.rs
│       └── consumer.rs
├── helpers/
│   └── database.rs            # Test helper functions
└── unit_tests.rs              # Unit tests (24 tests)
```

**Total**: 66 integration tests + 24 unit tests = 90 tests

---

## Environment Variables

### Required for Integration Tests
```bash
INTEGRATION_TESTS=true          # Enable integration tests
```

### Optional Configuration
```bash
# Docker mode (auto-detected in Docker containers)
DOCKER_CONTAINER=true           # Use Docker service names

# Custom addresses
GRPC_TEST_ADDR=custom:8022      # Override gRPC address
SCYLLADB_TEST_HOSTS=host1:9042,host2:9042
KAFKA_TEST_BROKERS=broker1:9092
REDIS_PASSWORD=your-password

# Authentication
TOKEN_SECRET=your-secret        # For opaque token generation
TEST_USE_REAL_AUTH=true         # Use real Redis auth (default: false)
```

---

## Test Modes

### 1. Unit Tests (Fast - 0.00s)
```bash
cargo test --lib
```
- **Count**: 24 tests
- **Infrastructure**: None required
- **Purpose**: Test pure logic, validation, conversions

### 2. Integration Tests - Local (Medium - ~5s)
```bash
INTEGRATION_TESTS=true cargo test --test integration -- --ignored
```
- **Count**: 66 tests
- **Infrastructure**: ScyllaDB, Redis, Kafka (via docker-compose)
- **Address**: `127.0.0.1:8022`
- **Purpose**: Test with real infrastructure locally

### 3. Integration Tests - Docker (Slow - ~60s)
```bash
bash tests/run-tests-docker.sh
```
- **Count**: 66 tests
- **Infrastructure**: Full Docker network
- **Address**: `service-22-kafka-messaging:8022`
- **Purpose**: Production-like environment testing

---

## Test Patterns

### Pattern 1: Health Check Test
```rust
#[tokio::test]
#[ignore]
async fn test_health_check() {
    if !helpers::should_run_integration_tests() {
        return;
    }

    let addr = helpers::get_test_grpc_addr();
    helpers::wait_for_service(&addr, 10).await.expect("Service not ready");

    let channel = tonic::transport::Channel::from_shared(format!("http://{}", addr))
        .expect("Invalid URI")
        .connect()
        .await
        .expect("Failed to connect");
    
    let mut client = HealthClient::new(channel);
    let response = client.check(Request::new(HealthCheckRequest {
        service: "".to_string(),
    })).await.unwrap();
    
    assert_eq!(response.get_ref().status, 1);  // SERVING
}
```

### Pattern 2: Authenticated gRPC Test
```rust
#[tokio::test]
#[ignore]
async fn test_create_topic() {
    if !helpers::should_run_integration_tests() {
        return;
    }

    let addr = helpers::get_test_grpc_addr();
    helpers::wait_for_service(&addr, 10).await.expect("Service not ready");

    let channel = tonic::transport::Channel::from_shared(format!("http://{}", addr))
        .expect("Invalid URI")
        .connect()
        .await
        .expect("Failed to connect");
    
    let mut client = TopicManagementClient::new(channel);
    
    // Add auth token
    let mut request = Request::new(CreateTopicRequest { ... });
    request = helpers::add_opaque_token_to_request(request).await;
    
    let response = client.create_topic(request).await.unwrap();
    assert!(response.get_ref().data.is_some());
}
```

---

## Troubleshooting

### Issue: "Service not ready after 10 retries"
**Solution**: Start infrastructure first
```bash
docker compose -f k8s/docker/docker-compose.yml up -d scylladb-node1 redis kafka
```

### Issue: "Failed to connect to Redis"
**Solution**: Check Redis password
```bash
export REDIS_PASSWORD=usc-platform-redis-secret-2025-11-30
```

### Issue: Tests pass locally but fail in Docker
**Solution**: Ensure `DOCKER_CONTAINER=true` is set in Docker environment

### Issue: "Connection refused" in Docker
**Solution**: Check Docker network
```bash
docker network ls | grep usc-network
docker network inspect docker_usc-network
```

---

## CI/CD Integration

### GitHub Actions Example
```yaml
name: Integration Tests

on: [push, pull_request]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v2
      
      - name: Start infrastructure
        run: docker compose -f k8s/docker/docker-compose.yml up -d
      
      - name: Wait for services
        run: sleep 30
      
      - name: Run integration tests
        run: |
          cd usc-22-rust-services/service-22-kafka-messaging
          INTEGRATION_TESTS=true cargo test --test integration -- --ignored
```

---

## Performance Benchmarks

| Test Type | Count | Duration | Infrastructure |
|-----------|-------|----------|----------------|
| Unit | 24 | 0.00s | None |
| Integration (Local) | 66 | ~5s | Docker Compose |
| Integration (Docker) | 66 | ~60s | Full Docker |

---

## Best Practices

### ✅ DO
- Run unit tests frequently (fast feedback)
- Run integration tests before commit
- Run Docker tests before deployment
- Use real infrastructure (no mocks)
- Verify specific values in assertions
- Clean up test data after tests

### ❌ DON'T
- Use fake assertions (`assert!(true)`)
- Mock infrastructure (use real Redis, ScyllaDB, Kafka)
- Skip integration tests (they catch real issues)
- Hardcode addresses (use helper functions)
- Leave test data in database

---

## References

- **Service-22 Pattern**: Gold standard for test structure
- **Testing Standards**: `.kiro/steering/reference/05-testing-standards.md`
- **Integration Test Fix**: `INTEGRATION_TEST_FIX_REPORT.md`

---

**Last Updated**: 2026-01-05  
**Maintainer**: Platform Team
