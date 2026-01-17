# Service-22: Kafka Messaging Service

Enterprise-grade event streaming and message processing service for USC Social Media Platform.

## 📋 Overview

**Kafka Messaging Service** provides reliable, scalable, and high-performance messaging infrastructure for all 23 microservices with real-time event processing, message queuing, and stream analytics capabilities.

## 🏗️ Architecture

- **Language**: Rust (Edition 2021, latest stable)
- **Architecture**: Porto pattern (api/, application/, infrastructure/)
- **Communication**: gRPC-only (Protocol Buffers via Tonic 0.12 + Prost 0.13)
- **Shared Library**: `usc-platform-shared` crate (path dependency)

## 📁 Project Structure

```tex
service-22-kafka-messaging/
├── src/
│   ├── api/              # API layer (gRPC)
│   ├── application/      # Business logic
│   └── infrastructure/   # External integrations
├── proto/                # Protocol Buffer definitions
├── tests/                # Test suite
└── migrations/           # Database migrations
```

## 🚀 Quick Star

### Prerequisites

- Rust (latest stable)
- Docker & Docker Compose
- ScyllaDB, Redis, Kafka, Schema Registry

### Running the Service

```bash

# Start infrastructure
cd ../../k8s/docker
docker-compose up -d

# Run service
cd ../../usc-22-rust-services/service-22-kafka-messaging
cargo run
```

## 🛡️ Dead Letter Queue (DLQ) Feature

Service-22 includes a comprehensive **Dead Letter Queue** system for handling message processing failures:

### DLQ Capabilities

- ✅ **Automatic Error Routing** - Failed messages automatically moved to DLQ
- ✅ **Exponential Backoff Retry** - 1s → 2s → 4s → max 30s
- ✅ **Status Tracking** - Transitions: failed → retrying → resolved
- ✅ **Pagination Support** - Cursor-based pagination for large DLQ queues
- ✅ **Comprehensive Logging** - Correlation IDs and structured logging
- ✅ **Metrics Integration** - dlq_messages_total, dlq_retries_total, etc.

### DLQ Documentation

- [DLQ Implementation Guide](./DLQ_IMPLEMENTATION_GUIDE.md) - Architecture and design
- [Docker DLQ Setup](./docs/DOCKER_DLQ_SETUP.md) - Docker environment setup
- [E2E Testing Guide](./docs/E2E_TESTING_GUIDE.md) - End-to-end testing procedures

### Quick DLQ Tes

```bash

# Start services with DLQ
docker-compose -f ../../k8s/docker/docker-compose.yml up -d
sleep 15

# Run DLQ integration tests
cargo test --test dlq_tests -- --ignored --nocapture

# Verify DLQ table
docker-compose exec scylladb cqlsh -e "
  USE kafka_messaging;
  SELECT COUNT(*) FROM dlq_messages;
"
```

## 📊 Test Status

All tests have been reviewed and are ready to run. See `ALL_TESTS_REVIEW_COMPLETE.md` for details.

- **gRPC Integration Tests**: 5 services reviewed ✅
- **Kafka Integration Tests**: 3 categories reviewed ✅
- **E2E Tests**: 4 workflows reviewed ✅
- **DLQ Integration Tests**: 12 test cases defined ✅

## 📚 Documentation

### Test Reviews

- `ALL_TESTS_REVIEW_COMPLETE.md` - Comprehensive test review summary
- `FINAL_REVIEW_SUMMARY.md` - Initial review summary
- `MINOR_ISSUES_FIXED.md` - Fixes applied

### Service Complete Summaries

- `SCHEMA_REGISTRY_COMPLETE.md`
- `STREAM_PROCESSING_COMPLETE.md`
- `MONITORING_COMPLETE.md`
- `CONSUMER_GROUP_MANAGEMENT_COMPLETE.md`
- `MESSAGE_CONSUMPTION_FIX.md`
- `KAFKA_ADMIN_COMPLETE.md`
- `KAFKA_PRODUCER_COMPLETE.md`
- `KAFKA_CONSUMER_COMPLETE.md`
- `TOPIC_LIFECYCLE_E2E_COMPLETE.md`
- `MESSAGE_FLOW_E2E_COMPLETE.md`
- `CONSUMER_GROUP_LIFECYCLE_E2E_COMPLETE.md`
- `MONITORING_WORKFLOW_E2E_COMPLETE.md`

### Additional Documentation

- `SERVICE-22-KAFKA-MESSAGING-SERVICE.md` - Service documentation
- `DOCKER.md` - Docker setup
- `SCYLLADB_PERFORMANCE_OPTIMIZATION.md` - ScyllaDB performance optimization guide
- `ROADMAP.md` - Development roadmap

## 🔧 Configuration

See `configs/` directory for configuration files.

## 🧪 Testing

```bash

# Run all tests
export INTEGRATION_TESTS=true
export KAFKA_TEST_BROKERS=localhost:9092
export TOKEN_SECRET=default-opaque-token-secret-min-32-chars-required-for-kafka-service

cargo test --test integration -- --ignored
cargo test --test e2e -- --ignored
```

## 📝 License

See workspace root for license information.
