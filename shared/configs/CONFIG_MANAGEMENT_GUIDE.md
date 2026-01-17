# Configuration Management Guide

## 📁 Directory Structure

```
shared/configs/                    # Templates & Standards
├── database-template.toml         # Database configuration template
└── CONFIG_MANAGEMENT_GUIDE.md     # This guide

usc-22-rust-services/
├── service-XX/configs/
│   └── config.toml               # Runtime configuration (service-specific)
```

## 🎯 Purpose & Usage

### `/shared/configs/` - Templates & Standards
- **Template files** for new services
- **Best practices documentation**
- **Consistency standards** across platform
- **Reference** for configuration updates

### `/service-XX/configs/` - Runtime Configuration
- **Actual configuration** loaded at runtime
- **Service-specific values** (ports, keyspaces, topics)
- **Environment-specific settings** (dev/staging/prod)

## 📝 Configuration Standards

### Database Configuration (REQUIRED)
```toml
[database]
nodes = ["scylladb-node1:9042", "scylladb-node2:9042", "scylladb-node3:9042"]
keyspace = "service_specific_keyspace"  # Change this!
replication_factor = 3
consistency_level = "QUORUM"
enabled = true
```

### Redis Configuration (REQUIRED)
```toml
[redis]
host = "redis-master-1"
port = 6379
password = "${REDIS_PASSWORD:-}"
db = 0
max_retries = 3
pool_size = 10
enabled = true
```

### Kafka Configuration (REQUIRED)
```toml
[kafka]
brokers = ["kafka-broker-1:9092", "kafka-broker-2:9092", "kafka-broker-3:9092"]
group_id = "service-XX"  # Change this!
topics = ["service-specific-events"]  # Change this!
```

## 🔧 Creating New Service Configuration

1. **Copy template**:
   ```bash
   cp shared/configs/database-template.toml usc-22-rust-services/service-XX/configs/config.toml
   ```

2. **Customize service-specific values**:
   - `keyspace`: Change to service-specific keyspace
   - `group_id`: Change to service-specific group ID
   - `topics`: Add service-specific topics
   - `port`: Add service-specific ports

3. **Add service-specific sections**:
   ```toml
   [server]
   host = "0.0.0.0"
   port = "80XX"  # Service-specific port
   
   [server.grpc]
   port = "80XX"
   ```

## ⚠️ Common Mistakes to Avoid

1. **❌ Wrong section names**:
   ```toml
   [scylla]  # Wrong - use [database]
   ```

2. **❌ Single node configuration**:
   ```toml
   nodes = ["scylladb:9042"]  # Wrong - use full cluster
   ```

3. **❌ Hardcoded passwords**:
   ```toml
   password = "mypassword"  # Wrong - use environment variables
   ```

## ✅ Validation Checklist

- [ ] Uses `[database]` section (not `[scylla]`)
- [ ] Uses full 3-node cluster configuration
- [ ] Uses environment variables for secrets
- [ ] Has service-specific keyspace
- [ ] Has service-specific group_id and topics
- [ ] Follows consistent naming patterns

## 🔄 Configuration Updates

When updating configurations:
1. Update template in `shared/configs/` first
2. Apply changes to all service configs
3. Test with Docker Compose
4. Document changes in this guide