# Database Migrations - Service-22 Kafka Messaging

## 📋 Overview

ScyllaDB database initialization và migration scripts cho Service-22 Kafka Messaging.

## 🚀 Quick Star

### Option 1: Using init-database.sh (Recommended)

```bash

# Run initialization script (handles everything automatically)
./migrations/init-database.sh

# Or with custom configuration
SCYLLADB_HOST=scylladb SCYLLADB_PORT=9042 SCYLLADB_KEYSPACE=kafka_db ./migrations/init-database.sh

# Skip wait (if ScyllaDB is already ready)
SKIP_WAIT=true ./migrations/init-database.sh
```

### Option 2: Using cqlsh (Manual)

```bash

# Connect to ScyllaDB
cqlsh scylladb 9042

# Run migrations in order
SOURCE 'migrations/scylladb/001_create_keyspace.cql';
SOURCE 'migrations/scylladb/002_create_schema_registry.cql';
SOURCE 'migrations/scylladb/003_create_topic_metadata.cql';
SOURCE 'migrations/scylladb/004_create_stream_processors.cql';
SOURCE 'migrations/scylladb/005_create_consumer_groups.cql';
```

### Option 3: Using Docker exec

```bash

# Run migrations via Docker
docker exec -i usc-scylladb cqlsh < migrations/scylladb/001_create_keyspace.cql
docker exec -i usc-scylladb cqlsh < migrations/scylladb/002_create_schema_registry.cql
docker exec -i usc-scylladb cqlsh < migrations/scylladb/003_create_topic_metadata.cql
docker exec -i usc-scylladb cqlsh < migrations/scylladb/004_create_stream_processors.cql
docker exec -i usc-scylladb cqlsh < migrations/scylladb/005_create_consumer_groups.cql
```

### Option 4: Manual Execution

```bash

# Connect to ScyllaDB
cqlsh localhost 9042

# Run migrations in order
USE kafka_db;
SOURCE 'migrations/scylladb/001_create_keyspace.cql';
SOURCE 'migrations/scylladb/002_create_schema_registry.cql';
SOURCE 'migrations/scylladb/003_create_topic_metadata.cql';
SOURCE 'migrations/scylladb/004_create_stream_processors.cql';
SOURCE 'migrations/scylladb/005_create_consumer_groups.cql';
```

## 📁 Directory Structure

```tex
migrations/
├── README.md                 # This file
├── init-database.sh          # Database initialization script (recommended)
└── scylladb/                 # ScyllaDB migration files
    ├── 001_create_keyspace.cql
    ├── 002_create_schema_registry.cql
    ├── 003_create_topic_metadata.cql
    ├── 004_create_stream_processors.cql
    ├── 005_create_consumer_groups.cql
    └── README.md             # Detailed migration documentation
```

## 🔧 Configuration

### Environment Variables

- `SCYLLADB_HOST` or `SCYLLADB_HOSTS` - ScyllaDB host(s) (default: `scylladb`)
- `SCYLLADB_PORT` - ScyllaDB port (default: `9042`)
- `SCYLLADB_KEYSPACE` - Keyspace name (default: `kafka_db`)
- `SKIP_WAIT` - Skip waiting for ScyllaDB (default: `false`)

### Development vs Production

## Development (localhost)

```bash
cqlsh localhost 9042
USE kafka_db;
SOURCE 'migrations/scylladb/001_create_keyspace.cql';
```

## Docker

```bash
docker exec -i usc-scylladb cqlsh < migrations/scylladb/001_create_keyspace.cql
```

## Production

```bash
cqlsh your-production-host 9042
USE kafka_db;
SOURCE 'migrations/scylladb/001_create_keyspace.cql';
```

## 📊 Database Schema

Sau khi chạy migrations, các tables sau sẽ được tạo:

1. **`schema_registry`** - Schema registry metadata
   - Stores Kafka message schema definitions
   - Version calculation in application layer
   - Protobuf BLOB fields for nested data

1. **`topic_metadata`** - Kafka topic metadata
   - Stores topic configurations
   - Tracks topic lifecycle (active, deleted, deprecated)
   - Protobuf BLOB fields for configs

1. **`stream_processors`** - Stream processor configurations
   - Stores processor metadata and configurations
   - Tracks processor status and dependencies
   - Protobuf BLOB fields for parameters and dependencies

1. **`consumer_groups`** - Consumer group states
   - Stores consumer group metadata
   - Tracks group members and coordinator
   - Protobuf BLOB fields for members

Xem chi tiết trong `scylladb/README.md`.

## ✅ Validation

Sau khi chạy migrations, verify bằng cách:

```bash

# Connect to ScyllaDB
cqlsh localhost 9042

# Use keyspace
USE kafka_db;

# Check tables
DESCRIBE TABLES;

# Check specific table
DESCRIBE TABLE schema_registry;
DESCRIBE TABLE topic_metadata;
DESCRIBE TABLE stream_processors;
DESCRIBE TABLE consumer_groups;
```

## ⚠️ Important Notes

- **Idempotent**: Scripts có thể chạy nhiều lần an toàn (uses `IF NOT EXISTS`)
- **Order Matters**: Migrations phải chạy theo thứ tự (001 → 005)
- **No Data Loss**: Migrations chỉ tạo tables, không xóa data
- **Protobuf Storage**: Nested data stored as BLOB (Protobuf bytes), not JSON

## 🐛 Troubleshooting

### Error: "cqlsh: command not found"

```bash

# Install ScyllaDB/Cassandra client tools

# macOS
brew install cassandra

# Ubuntu/Debian
sudo apt-get install cassandra-tools

# Or use Docker
docker exec -it usc-scylladb cqlsh
```

### Error: "Cannot connect to ScyllaDB"

```bash

# Check if ScyllaDB is running
docker ps | grep scylladb

# Check connection
cqlsh localhost 9042

# Check with Docker
docker exec usc-scylladb nodetool status
```

### Error: "Keyspace does not exist"

Keyspace sẽ được tạo bởi migration 001. Nếu vẫn lỗi, kiểm tra:

- ScyllaDB server đang chạy
- Network connectivity
- Permissions

## 📝 Migration Files

Chi tiết về từng migration file:

- `001_create_keyspace.cql` - Create keyspace với replication settings
- `002_create_schema_registry.cql` - Schema registry table với Protobuf BLOB fields
- `003_create_topic_metadata.cql` - Topic metadata table với Protobuf BLOB fields
- `004_create_stream_processors.cql` - Stream processors table với Protobuf BLOB fields
- `005_create_consumer_groups.cql` - Consumer groups table với Protobuf BLOB fields

Xem chi tiết trong `scylladb/README.md`.
