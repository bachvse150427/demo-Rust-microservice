# ScyllaDB Migrations - Service-22 Kafka Messaging

## 📋 Overview

ScyllaDB migrations cho Service-22 Kafka Messaging. Tất cả migrations được đặt trong thư mục `scylladb/`.

## 🗄️ Database Schema

### Keyspace: `kafka_db`

Replication strategy: SimpleStrategy với replication_factor = 3

### Tables

1. **`schema_registry`** - Schema metadata
   - Primary Key: `(subject, version)`
   - Secondary Index: `schema_id` (for lookups)
   - JSON Fields: `refs`, `metadata` (stored as TEXT)

1. **`topic_metadata`** - Topic metadata
   - Primary Key: `topic_name`
   - JSON Fields: `configs` (stored as TEXT)

1. **`stream_processors`** - Stream processor metadata
   - Primary Key: `processor_id`
   - JSON Fields: `parameters`, `dependencies` (stored as TEXT)

1. **`consumer_groups`** - Consumer group metadata
   - Primary Key: `group_id`
   - JSON Fields: `members` (stored as TEXT)

## 🚀 Running Migrations

### Using cqlsh (Recommended)

```bash

# Connect to ScyllaDB
docker exec -it usc-scylladb cqlsh

# Or from hos
cqlsh localhost 9042

# Run migrations in order
SOURCE 'migrations/scylladb/001_create_keyspace.cql';
SOURCE 'migrations/scylladb/002_create_schema_registry.cql';
SOURCE 'migrations/scylladb/003_create_topic_metadata.cql';
SOURCE 'migrations/scylladb/004_create_stream_processors.cql';
SOURCE 'migrations/scylladb/005_create_consumer_groups.cql';
```

### Manual Execution

```bash

# Copy migration files to container
docker cp migrations/scylladb/001_create_keyspace.cql usc-scylladb:/tmp/

# Execute via cqlsh
docker exec -it usc-scylladb cqlsh -f /tmp/001_create_keyspace.cql
```

### Using Docker Exec

```bash

# Execute all migrations
for file in migrations/scylladb/*.cql; do
    docker exec -i usc-scylladb cqlsh < "$file"
done
```

## 📝 Migration Order

1. `001_create_keyspace.cql` - Create keyspace
1. `002_create_schema_registry.cql` - Schema registry table
1. `003_create_topic_metadata.cql` - Topic metadata table
1. `004_create_stream_processors.cql` - Stream processors table
1. `005_create_consumer_groups.cql` - Consumer groups table

## 🔍 Verification

Sau khi chạy migrations, verify bằng cách:

```cql
-- Connect to ScyllaDB
USE kafka_db;

-- Check tables
DESCRIBE TABLES;

-- Check schema_registry table
SELECT * FROM schema_registry LIMIT 1;

-- Check topic_metadata table
SELECT * FROM topic_metadata LIMIT 1;

-- Check stream_processors table
SELECT * FROM stream_processors LIMIT 1;

-- Check consumer_groups table
SELECT * FROM consumer_groups LIMIT 1;

-- Check indexes
DESCRIBE INDEXES;
```

## ⚠️ Notes

- **JSON Storage**: JSON fields are stored as TEXT and parsed in application layer
- **No Triggers**: Version calculation is handled in application layer
- **Secondary Indexes**: Use ALLOW FILTERING for queries on secondary indexes
- **Consistency**: Default consistency level is QUORUM (can be configured)
- **Partition Keys**: Optimized for primary key lookups

## 🔄 Differences from ScyllaDB

 | Feature | ScyllaDB | ScyllaDB | 
 | --------- | ----------- | ---------- | 
 | **JSON** | JSONB (native) | TEXT (parse in app) | 
 | **Triggers** | Supported | Not supported | 
 | **Functions** | PL/pgSQL | Not supported | 
 | **ON CONFLICT** | Supported | IF NOT EXISTS / IF EXISTS | 
 | **Indexes** | Multiple types | Secondary indexes (limited) | 
 | **Transactions** | Full ACID | Lightweight (per partition) | 
