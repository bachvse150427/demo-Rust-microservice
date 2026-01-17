# ✅ Automatic Migration on Startup

**Date**: 2024-12-19
**Status**: ✅ **CONFIGURED** - Migrations run automatically on container startup

---

## 🔧 How It Works

### 1. Container Startup

When `service-22-kafka-messaging` container starts:

1. `docker-start.sh` is executed
1. Checks `SKIP_DB_INIT` environment variable
1. If `SKIP_DB_INIT != true`, runs `init-database.sh`
1. `init-database.sh` creates keyspace and all tables
1. Service starts after database initialization

### 2. Migration Execution

- **Keyspace Creation** (001_create_keyspace.cql):
  - Removes `USE` statemen
  - Executes without `-k` flag
  - Handles "already exists" gracefully

- **Table Creation** (002-005):
  - Removes `USE` statements
  - Executes with `-k kafka_db` flag
  - Handles "already exists" gracefully

### 3. Error Handling

- ✅ "already exists" errors are ignored (idempotent)
- ❌ Other errors cause migration to fail
- Error output is logged for debugging

---

## 📋 Migration Files

1. **001_create_keyspace.cql** - Creates `kafka_db` keyspace
1. **002_create_schema_registry.cql** - Creates `schema_registry` table + indexes
1. **003_create_topic_metadata.cql** - Creates `topic_metadata` table + indexes
1. **004_create_stream_processors.cql** - Creates `stream_processors` table + indexes
1. **005_create_consumer_groups.cql** - Creates `consumer_groups` table + indexes

---

## ⚙️ Configuration

### Environment Variables

- `SKIP_DB_INIT=false` (default) - Run migrations on startup
- `SKIP_DB_INIT=true` - Skip migrations (for testing)

### Manual Execution

```bash

# Run migrations manually
docker exec usc-kafka-messaging-rust /app/migrations/init-database.sh

# Skip migrations on next startup
docker exec usc-kafka-messaging-rust bash -c "SKIP_DB_INIT=true /app/docker-start.sh"
```

---

## ✅ Verification

After container startup, verify tables:

```bash
docker exec usc-scylladb cqlsh -e "USE kafka_db; SELECT table_name FROM system_schema.tables WHERE keyspace_name = 'kafka_db';"
```

**Expected**: 4 tables (schema_registry, topic_metadata, stream_processors, consumer_groups)

---

## 🔍 Troubleshooting

### Migration Fails

1. Check logs: `docker-compose logs service-22-kafka-messaging`
1. Check error output in logs
1. Verify ScyllaDB is running: `docker-compose ps scylladb`
1. Manually run migration: `docker exec usc-kafka-messaging-rust /app/migrations/init-database.sh`

### Tables Not Created

1. Check if keyspace exists: `docker exec usc-scylladb cqlsh -e "DESCRIBE KEYSPACES;"`
1. Check migration logs for errors
1. Manually create missing tables if needed

---

**Last Updated**: 2024-12-19
**Status**: ✅ **READY** - Automatic migration configured
