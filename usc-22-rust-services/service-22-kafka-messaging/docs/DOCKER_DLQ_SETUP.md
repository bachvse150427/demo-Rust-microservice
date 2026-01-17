# Docker Setup for DLQ (Dead Letter Queue)

This document describes how to set up the Docker environment for testing and running the Service-22 DLQ feature.

## 🐳 Docker Compose Setup

### Prerequisites

- Docker & Docker Compose installed
- 4GB+ available RAM
- Ports available: 9042 (ScyllaDB), 9092 (Kafka), 6379 (Redis), 8022 (gRPC)

### Quick Star

#### 1. Start All Services

```bash

# Navigate to project roo
cd /Users/alan-hnb/Desktop/XXXX/usc-platform

# Start services with DLQ initialization
docker-compose -f k8s/docker/docker-compose.yml up -d

# Wait for services to be ready
sleep 15

# Verify all services running
docker-compose -f k8s/docker/docker-compose.yml ps
```

Expected output:

```tex
NAME                      STATUS
scylladb                  Up (healthy)
kafka                     Up
redis                     Up
```

#### 2. Verify DLQ Tables Created

Access ScyllaDB:

```bash

# Open CQL shell
docker-compose -f k8s/docker/docker-compose.yml exec scylladb cqlsh

# List tables
DESCRIBE TABLES;

# Verify DLQ table exists
SELECT * FROM kafka_messaging.dlq_messages LIMIT 1;
```

#### 3. Run Integration Tests

```bash

# Run all DLQ tests
cargo test --test dlq_tests -- --ignored --nocapture --test-threads=1

# Run specific tes
cargo test --test dlq_tests::dlq_tests::test_store_dlq_message -- --ignored --nocapture
```

---

## 📝 DLQ Database Schema

The following table is created automatically on startup:

### `dlq_messages` Table

**Keyspace:** `kafka_messaging`

## Definition

```sql
CREATE TABLE IF NOT EXISTS kafka_messaging.dlq_messages (
    dlq_message_id          TEXT PRIMARY KEY,
    original_topic          TEXT,
    original_partition      INT,
    original_offset         BIGINT,
    message_key             TEXT,
    message_payload         BLOB,
    error_reason            TEXT,
    error_code              TEXT,
    status                  TEXT,
    retry_count             INT,
    source_service          TEXT,
    correlation_id          TEXT,
    created_at              TIMESTAMP,
    attempted_at            TIMESTAMP,
    retry_scheduled_at      TIMESTAMP,
    resolved_at             TIMESTAMP,

    PRIMARY KEY (dlq_message_id)
) WITH CLUSTERING ORDER BY (created_at DESC)
  AND default_time_to_live = 2592000
  AND gc_grace_seconds = 0;

-- Secondary index on original_topic
CREATE INDEX IF NOT EXISTS ON kafka_messaging.dlq_messages (original_topic);

-- Secondary index on status
CREATE INDEX IF NOT EXISTS ON kafka_messaging.dlq_messages (status);
```

**TTL:** 30 days (automatic cleanup)

## Features

- Partitioned by `dlq_message_id`
- Clustered by `created_at DESC` (time-series ordering)
- Secondary indexes on `original_topic` and `status`
- Automatic cleanup after 30 days

---

## 🔧 Configuration

### Environment Variables

Set in `.env` or passed to docker-compose:

```bash

# ScyllaDB
SCYLLADB_HOST=scylladb
SCYLLADB_PORT=9042
SCYLLADB_KEYSPACE=kafka_messaging

# Kafka
KAFKA_BROKERS=kafka:9092

# Redis
REDIS_URL=redis://redis:6379

# Service-22 gRPC
GRPC_PORT=8022
```

### Docker Compose Override

To customize the setup, create `docker-compose.override.yml`:

```yaml
version: '3.8'

services:
  scylladb:
    environment:
      SCYLLA_SEEDS: "scylladb"
    volumes:
      - scylladb_data:/var/lib/scylla
      - ./k8s/docker/init-scripts:/docker-entrypoint-initdb.d

  service-22:
    environment:
      RUST_LOG: service_22_kafka_messaging=debug
    ports:
      - "8022:8022"
    volumes:
      - .:/workspace

volumes:
  scylladb_data:
```

---

## 🚀 Running Service-22 in Docker

### Build Docker Image

```bash

# Build image
docker build -t service-22:lates
  -f usc-22-rust-services/service-22-kafka-messaging/Dockerfile
  .

# Verify image created
docker images | grep service-22
```

### Run Service in Docker Compose

```bash

# Start all services including service-22
docker-compose -f k8s/docker/docker-compose.yml up -d

# Check service logs
docker-compose -f k8s/docker/docker-compose.yml logs -f service-22

# Access gRPC endpoint
grpcurl -plaintext localhost:8022 kafka.v1.MessageConsumption/PublishMessage
```

### View Container Logs

```bash

# Service-22 logs
docker-compose logs -f service-22

# ScyllaDB logs
docker-compose logs -f scylladb

# Kafka logs
docker-compose logs -f kafka
```

---

## 📊 Testing Workflows

### Workflow 1: Basic Integration Tes

```bash

# 1. Start services
docker-compose -f k8s/docker/docker-compose.yml up -d
sleep 15

# 2. Run integration tests
cargo test --test dlq_tests -- --ignored --nocapture

# 3. Check results
echo "✅ Integration tests complete"

# 4. Clean up
docker-compose -f k8s/docker/docker-compose.yml down
```

### Workflow 2: Manual DLQ Testing

```bash

# 1. Start services
docker-compose up -d

# 2. Open CQL shell
docker-compose exec scylladb cqlsh

# 3. Run test queries
USE kafka_messaging;

-- Insert test message
INSERT INTO dlq_messages (
    dlq_message_id, original_topic, original_partition, original_offset,
    message_key, message_payload, error_reason, error_code, status,
    retry_count, created_a
) VALUES (
    'test-dlq-001', 'test-topic', 0, 1000,
    'test-key', textAsBlob('test payload'), 'Processing failed', 'TEST_ERROR',
    'failed', 0, toTimestamp(now())
);

-- Query test message
SELECT * FROM dlq_messages WHERE dlq_message_id = 'test-dlq-001';

-- List all DLQ messages
SELECT dlq_message_id, original_topic, status, retry_count FROM dlq_messages;

# 4. Exit CQL
exit;
```

### Workflow 3: E2E Testing

```bash

# 1. Start services
docker-compose up -d
sleep 15

# 2. Publish test message
cargo run --bin service-22 -- publish
  --topic test-topic
  --key test-key
  --payload '{"invalid": json}'  # Invalid to trigger error

# 3. Monitor DLQ
docker-compose exec scylladb cqlsh
USE kafka_messaging;
SELECT * FROM dlq_messages;

# 4. Verify retry scheduled
SELECT dlq_message_id, status, retry_count, retry_scheduled_a
FROM dlq_messages
WHERE status = 'retrying';

# 5. Wait and check retry
sleep 5
SELECT retry_count FROM dlq_messages WHERE dlq_message_id = '...';
```

---

## 🐛 Troubleshooting

### ScyllaDB Not Ready

**Problem:** Services timeout waiting for database

## Solution

```bash

# Check if ScyllaDB is running
docker-compose ps scylladb

# Check logs
docker-compose logs scylladb | tail -20

# Wait longer
sleep 30

# Verify connection
docker-compose exec scylladb cqlsh -e "DESCRIBE KEYSPACES;"
```

### DLQ Table Not Created

**Problem:** Table not found when running tests

## Solution

```bash

# Verify initialization script ran
docker-compose logs scylladb | grep -i "dlq"

# Manually create table
docker-compose exec scylladb cqlsh < k8s/docker/init-scripts/dlq-init.cql

# Verify table created
docker-compose exec scylladb cqlsh -e "USE kafka_messaging; DESCRIBE TABLES;"
```

### Port Conflicts

**Problem:** Ports already in use

## Solution

```bash

# Check port usage
lsof -i :9042  # ScyllaDB
lsof -i :9092  # Kafka
lsof -i :6379  # Redis
lsof -i :8022  # gRPC

# Kill conflicting processes
kill -9 <PID>

# Or use different ports in docker-compose.override.yml
```

### Out of Memory

**Problem:** Docker containers crash with OOM errors

## Solution

```bash

# Check memory usage
docker stats

# Clean up unused containers/images
docker system prune -a

# Increase Docker memory limi

# macOS: Docker Desktop → Preferences → Resources → Memory: 6GB+

# Linux: Edit /etc/docker/daemon.json
```

---

## 📈 Performance Testing

### Load Test: Store 1000 DLQ Messages

```bash

# Run load tes
cargo test --test dlq_tests::dlq_tests::test_concurrent_operations
  -- --ignored --nocapture

# Monitor during tes
docker stats
```

## Expected Results

- All operations complete in <2 seconds
- CPU usage <50%
- Memory stable

### Latency Test: Individual Operations

```bash

# Test individual operation latency
time cargo test --test dlq_tests::dlq_tests::test_store_dlq_message
  -- --ignored --nocapture
```

## Expected Latencies

- Store: <10ms
- Retrieve: <5ms
- Update: <8ms
- Pagination: <20ms

---

## 🔐 Security Notes

### Production Considerations

1. **Authentication**
   - Set `SCYLLADB_USERNAME` and `SCYLLADB_PASSWORD`
   - Use TLS for connections

1. **Network**
   - Don't expose ports 9042, 9092 to public interne
   - Use VPC/private networks in production
   - Implement firewall rules

1. **Data**
   - Enable encryption at res
   - Enable encryption in transi
   - Implement backup strategy
   - Set appropriate TTLs

### Example Production Docker Compose

```yaml
version: '3.8'

services:
  scylladb:
    environment:
      SCYLLA_SEEDS: "scylladb"
      SCYLLADB_USERNAME: scylla
      SCYLLADB_PASSWORD: ${SCYLLADB_PASSWORD}
    volumes:
      - scylladb_data:/var/lib/scylla
    ports:
      - "127.0.0.1:9042:9042"  # Localhost only

  service-22:
    environment:
      RUST_LOG: service_22_kafka_messaging=info
      TLS_CERT: /etc/certs/service-22.cr
      TLS_KEY: /etc/certs/service-22.key
    ports:
      - "127.0.0.1:8022:8022"
    volumes:
      - /etc/certs:/etc/certs:ro

  kafka:
    environment:
      KAFKA_SECURITY_INTER_BROKER_PROTOCOL: SSL
      KAFKA_SSL_KEYSTORE_LOCATION: /etc/kafka/secrets/kafka.keystore.jks
      KAFKA_SSL_TRUSTSTORE_LOCATION: /etc/kafka/secrets/kafka.truststore.jks
    ports:
      - "127.0.0.1:9092:9092"
    volumes:
      - /etc/kafka/secrets:/etc/kafka/secrets:ro
```

---

## 📚 Related Documentation

- [DLQ Implementation Guide](../DLQ_IMPLEMENTATION_GUIDE.md)
- [Service-22 Completion Summary](../SERVICE-22-COMPLETION-SUMMARY.md)
- [Integration Tests](../tests/integration/dlq_tests.rs)

---

## ✅ Quick Checklis

- [ ] Docker & Docker Compose installed
- [ ] 4GB+ RAM available
- [ ] Ports 9042, 9092, 6379, 8022 available
- [ ] Clone/pull latest code
- [ ] Run `docker-compose up -d`
- [ ] Wait 15 seconds for services ready
- [ ] Verify with `docker-compose ps`
- [ ] Run integration tests
- [ ] Check DLQ tables created
- [ ] Review logs for errors
- [ ] Run through test workflows

---

**Last Updated:** 2025-11-30
**Service:** service-22-kafka-messaging
**Version:** 1.0.0
