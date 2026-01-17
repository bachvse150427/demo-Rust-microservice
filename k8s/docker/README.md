# USC Platform Docker Infrastructure

## Quick Start

```bash
# Start all infrastructure
./start-infrastructure.sh

# Start all services
./start-services.sh

# Health check
./scripts/health-check-all.sh
```

## Architecture

### Infrastructure Services

| Service | Port | Description |
|---------|------|-------------|
| ScyllaDB Cluster | 9042-9044 | 3-node cluster (RF=3) |
| Redis Cluster | 6379-6384 | 3 masters + 3 replicas |
| Kafka Cluster | 9092-9094 | 3 brokers (KRaft mode) |
| Schema Registry | 8081 | Kafka schema management |
| ClickHouse | 8123, 9000 | Analytics database |
| InfluxDB | 8086 | Time-series metrics |
| Qdrant | 6333, 6334 | Vector database |
| Quickwit | 7280 | Full-text search |
| MinIO | 9030, 9031 | Object storage (S3) |
| Prometheus | 9091 | Metrics collection |
| Grafana | 3000 | Dashboards |

### USC Services (23 Rust Microservices)

| Service | gRPC Port | Metrics Port |
|---------|-----------|--------------|
| 01 Gateway | 8001 | 9001 |
| 02 Auth | 8002 | 9002 |
| 03 User | 8003 | 9003 |
| 04 Blockchain | 8004 | 9004 |
| 05 Wallet | 8005 | 9005 |
| 06 Security | 8006 | 9006 |
| 07 Caching | 8007 | 9007 |
| 08 Monitoring | 8008 | 9008 |
| 09-23 | 8009-8023 | 9009-9023 |

## Commands

```bash
# Start specific service
docker-compose up -d service-01-gateway

# View logs
docker-compose logs -f service-01-gateway

# Rebuild service
docker-compose up -d --build service-01-gateway

# Stop all
docker-compose down

# Stop and remove volumes
docker-compose down -v
```

## Health Checks

```bash
# All services
./scripts/health-check-all.sh

# Redis cluster
./scripts/redis-cluster-health.sh

# Kafka cluster
./scripts/kafka-cluster-health.sh

# ScyllaDB cluster
./verify-scylla-cluster.sh
```

## Monitoring

- **Prometheus**: http://localhost:9091
- **Grafana**: http://localhost:3000 (admin/admin)
- **Service Metrics**: http://localhost:900X/metrics

## Environment Variables

Key environment variables (set in `.env` or docker-compose):

```bash
REDIS_PASSWORD=usc-platform-redis-secret-2025-11-30
TOKEN_SECRET=your-super-secret-token-key-change-in-production-min-32-chars
```

## Troubleshooting

### ScyllaDB not starting
```bash
docker-compose restart scylladb-node1 scylladb-node2 scylladb-node3
docker exec usc-scylladb-node1 nodetool status
```

### Kafka broker issues
```bash
docker-compose logs kafka-broker-1
./scripts/kafka-cluster-health.sh
```

### Redis cluster issues
```bash
docker-compose logs redis-master-1
./scripts/redis-cluster-health.sh
```
