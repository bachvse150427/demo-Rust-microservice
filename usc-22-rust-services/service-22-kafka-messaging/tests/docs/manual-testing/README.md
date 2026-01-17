# Manual Testing Scripts (Reference Only)

**Status**: 📚 **REFERENCE ONLY - NOT FOR AUTOMATED TESTING**

---

## ⚠️ Important Notice

These bash scripts are **OBSOLETE** for automated testing. They are kept here for **reference and manual testing only**.

**For automated testing, use Rust integration tests instead:**
```bash
# Run Rust integration tests (RECOMMENDED)
INTEGRATION_TESTS=true cargo test --test integration -- --ignored
```

---

## 📋 What Are These Scripts?

These are **legacy bash scripts** that use `grpcurl` to manually test gRPC endpoints. They were used before Rust integration tests were implemented.

**Technology**:
- Bash scripting
- `grpcurl` (external CLI tool)
- Manual JSON construction
- String-based assertions

---

## 🎯 When to Use These Scripts

### ✅ Good Use Cases

1. **Manual Testing**: Quick ad-hoc testing of gRPC endpoints
   ```bash
   # Test a single endpoint manually
   ./test_topic_management.sh
   ```

2. **Documentation**: Learn how to call gRPC endpoints with grpcurl
   ```bash
   # See example grpcurl commands
   cat test_topic_management.sh
   ```

3. **Debugging**: Test endpoints outside of Rust test framework
   ```bash
   # Test with custom data
   GRPC_HOST=staging.example.com ./test_all.sh
   ```

### ❌ Bad Use Cases

1. **Automated Testing**: Use Rust tests instead (better type safety, assertions)
2. **CI/CD Pipeline**: Use `cargo test` instead (no external dependencies)
3. **Production Testing**: Use Rust tests with real infrastructure

---

## 📁 Available Scripts

### Master Scripts

| Script | Purpose | Usage |
|--------|---------|-------|
| `test_all.sh` | Run all service tests | `./test_all.sh` |
| `run_tests_docker.sh` | Run tests in Docker | `./run_tests_docker.sh` |
| `run_integration_tests.sh` | Run integration tests | `./run_integration_tests.sh` |
| `run_tests_in_container.sh` | Run in container | `./run_tests_in_container.sh` |

### Service-Specific Tests

| Script | Service | Tests |
|--------|---------|-------|
| `test_topic_management.sh` | Topic Management | CreateTopic, GetTopic, etc. |
| `test_consumer_group_management.sh` | Consumer Group | CreateGroup, GetGroup, etc. |
| `test_message_consumption.sh` | Message Consumption | Subscribe, CommitOffset, etc. |
| `test_message_publishing.sh` | Message Publishing | Publish, PublishBatch, etc. |
| `test_schema_registry.sh` | Schema Registry | RegisterSchema, GetSchema, etc. |
| `test_stream_processing.sh` | Stream Processing | CreateStream, ProcessStream, etc. |
| `test_monitoring.sh` | Monitoring | GetMetrics, GetHealth, etc. |

### Helper Scripts

| Script | Purpose |
|--------|---------|
| `generate_opaque_token.sh` | Generate auth token for testing |
| `run_schema_registry_tests.sh` | Schema registry specific tests |

---

## 🚀 Quick Start (Manual Testing)

### Prerequisites

```bash
# Install grpcurl
brew install grpcurl  # macOS
# or
go install github.com/fullstorydev/grpcurl/cmd/grpcurl@latest

# Install jq (for JSON parsing)
brew install jq  # macOS

# Install PyJWT (for token generation)
pip3 install PyJWT
```

### Run Tests

```bash
# 1. Start service (if not running)
docker compose -f k8s/docker/docker-compose.yml up -d service-22-kafka-messaging

# 2. Run all tests
cd tests/docs/manual-testing
./test_all.sh

# 3. Or run specific service test
./test_topic_management.sh
```

### Environment Variables

```bash
# Customize test environment
export GRPC_HOST=localhost
export GRPC_PORT=8022
export TOKEN_SECRET=your-secret-key

# Run tests
./test_all.sh
```

---

## 📖 Example: Manual Testing with grpcurl

### Test CreateTopic Endpoint

```bash
# Generate auth token
OPAQUE_TOKEN=$(./generate_opaque_token.sh)

# Call CreateTopic
grpcurl \
    -plaintext \
    -H "authorization: Bearer ${OPAQUE_TOKEN}" \
    -d '{
        "topic_name": "my-test-topic",
        "partition_count": 3,
        "replication_factor": 2,
        "correlation_id": "dGVzdC1jb3JyLWlk"
    }' \
    localhost:8022 \
    kafka.v1.TopicManagementService/CreateTopic
```

### Test with Custom Data

```bash
# Test with specific topic name
TEST_TOPIC="my-custom-topic" ./test_topic_management.sh

# Test against staging environment
GRPC_HOST=staging.example.com GRPC_PORT=8022 ./test_all.sh
```

---

## 🔄 Migration to Rust Tests

These bash scripts have been **replaced by Rust integration tests** which provide:

### Advantages of Rust Tests

| Feature | Bash Scripts | Rust Tests |
|---------|-------------|------------|
| **Type Safety** | ❌ None | ✅ Full proto types |
| **Assertions** | ❌ String matching | ✅ Specific values |
| **Maintainability** | ❌ Hard | ✅ Easy |
| **CI/CD** | ⚠️ Requires grpcurl | ✅ Native cargo test |
| **Speed** | ⚠️ Slow | ✅ Fast |
| **Coverage** | ~20-30 calls | 50+ tests |

### Rust Test Example

```rust
// tests/integration/grpc/topic_management.rs
#[tokio::test]
#[ignore]
async fn test_create_topic() {
    if !helpers::should_run_integration_tests() {
        return;
    }

    let mut client = create_test_client().await;
    
    let request = CreateTopicRequest {
        topic_name: "test-topic".to_string(),
        partition_count: 3,
        replication_factor: 2,
        ..Default::default()
    };

    let response = client.create_topic(request).await.unwrap();
    let data = response.into_inner().data.unwrap();
    
    // ✅ Type-safe assertions
    assert_eq!(data.partition_count, 3);
    assert_eq!(data.replication_factor, 2);
}
```

---

## 📊 Comparison: Bash vs Rust Tests

### Coverage Comparison (Verified)

```bash
# Bash scripts: ~20-30 manual calls
ls *.sh | wc -l
# Output: 13 scripts

# Rust tests: 50 automated tests
grep -r "async fn test_" ../../tests/integration/grpc/*.rs | wc -l
# Output: 50 tests
```

### Why Rust Tests are Better

1. ✅ **Type Safety**: Compile-time checking of proto messages
2. ✅ **Better Assertions**: Verify specific values, not just existence
3. ✅ **Easier Maintenance**: Rust code vs bash scripts
4. ✅ **CI/CD Ready**: No external dependencies (grpcurl, jq)
5. ✅ **Faster**: Compiled Rust vs interpreted bash
6. ✅ **Better Coverage**: 50 tests vs ~20-30 calls

---

## 🎯 Recommendation

### For Automated Testing
```bash
# ✅ USE THIS (Rust integration tests)
INTEGRATION_TESTS=true cargo test --test integration -- --ignored
```

### For Manual Testing
```bash
# ✅ USE THIS (bash scripts for quick manual tests)
cd tests/docs/manual-testing
./test_topic_management.sh
```

### For CI/CD
```bash
# ✅ USE THIS (Rust tests in CI/CD pipeline)
cargo test --all-targets
```

---

## 📚 Additional Resources

- **Rust Integration Tests**: `../../integration/grpc/`
- **Test Comparison Report**: `../../../BASH_SCRIPTS_VS_RUST_TESTS.md`
- **Testing Standards**: `../../../.kiro/steering/00-CORE.md`

---

## 🚀 Production Migration (Future)

### Current State (Development)

These bash scripts currently use **local token generation** with Redis cluster, which has some limitations:
- ⚠️ Token generation works when run directly
- ⚠️ Subshell execution `$()` has bash array issues
- ⚠️ Only suitable for local development

### Future State (Production)

After Service-22 is completed and production infrastructure is ready, these scripts will be migrated to use:
- ✅ **Auth Service** (Keycloak) for token generation
- ✅ **API Gateway** (Kong) for JWT validation
- ✅ **Standard OAuth2/OpenID Connect** flow
- ✅ **No bash limitations** - simple curl to Auth service

### Migration Documents

📋 **Complete migration guide available**:
- **[PRODUCTION_MIGRATION_GUIDE.md](./PRODUCTION_MIGRATION_GUIDE.md)** - Detailed step-by-step guide
- **[MIGRATION_CHECKLIST.md](./MIGRATION_CHECKLIST.md)** - Quick checklist for implementation

**Timeline**: After Service-22 completion (estimated 5-8 days)

**What will change**:
```bash
# Before (Development)
TOKEN=$(bash generate_opaque_token.sh)  # Local Redis, has limitations

# After (Production)
TOKEN=$(bash auth_client.sh)  # Keycloak Auth service, no limitations ✅
```

**Benefits after migration**:
- ✅ Standard OAuth2/JWT flow
- ✅ Centralized authentication
- ✅ No bash script limitations
- ✅ Production-ready
- ✅ Works with all services

---

## ✅ Summary

**Purpose**: 📚 Reference and manual testing only

**Status**: ✅ Kept for reference, ❌ Not for automated testing

**Current**: Development mode with local token generation

**Future**: Production mode with Auth service (see migration guides)

**Recommendation**: Use Rust integration tests for automated testing, use these scripts for manual ad-hoc testing only.

---

**Last Updated**: 2026-01-05  
**Maintained**: For reference only  
**Automated Testing**: Use Rust tests instead  
**Production Migration**: See PRODUCTION_MIGRATION_GUIDE.md
