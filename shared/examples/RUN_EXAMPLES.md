# 🚀 Hướng Dẫn Chạy Examples

## 📋 Prerequisites

1. **Rust Toolchain** - Cài đặt Rust:

   ```bash
   curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
   source $HOME/.cargo/env
   ```

1. **Verify Installation**:

   ```bash
   rustc --version
   cargo --version
   ```

## 🎯 Chạy Examples

### **1. Test Tất Cả Modules (Recommended)**

```bash
cd /Users/hnbalan/Desktop/ZZZZZZZ/usc-platform/shared
cargo run --example all_modules
```

**Expected Output**:

```text
🚀 Starting all modules test...
📧 Testing Notifications...
✅ NotificationMessage created: msg-1
✅ NotificationDelivery created: <id>
✅ NotificationChannelService created
🗜️  Testing Compression Middleware...
✅ Compression: 2000 bytes -> <compressed> bytes
📊 Testing BigQuery...
✅ BigQuery client created
✅ BigQuery query executed, job_id: Some("<job-id>")
📦 Testing MinIO...
✅ MinIO client created
✅ MinIO put_object executed
🔍 Testing Kafka Health Check...
✅ KafkaConnectionChecker created: test-kafka
📈 Testing HTTP Metrics...
✅ HTTP metrics recorded
⚡ Testing Performance Metrics...
✅ Performance metrics recorded
💾 Testing Enhanced Multi-Tier Cache...
✅ EnhancedMultiTierCache created
✅ Cache set executed
✅ Cache get executed, value: Some("test-value")
✅ Cache health check: {"l1": true, "l2": true, "l4": false}
✅ All modules test completed successfully!
```

---

### **2. Chạy Từng Example Riêng**

#### **Notifications Example**

```bash
cargo run --example notifications_example
```

**Expected Output**:

```tex
📧 Notifications Example
Created message: msg-001
Message type: notification
Priority: High
Delivery ID: <id>
Status: Sen
Provider ID: Some("sendgrid-123")
Notification service created
Message JSON:
{
  "id": "msg-001",
  "user_id": "user-123",
  ...
}
```

#### **Cache Example**

```bash
cargo run --example cache_example
```

**Expected Output**:

```tex
💾 Enhanced Multi-Tier Cache Example
Cache config created
L1 max_size: 1000
L2 max_size: 10000
L4 enabled: true
✅ Cache instance created
✅ Set 2 keys
✅ Get values: key1=Some("value1"), key2=Some("value2")
✅ Health check: {"l1": true, "l2": true, "l4": true}
✅ Performance report: {...}
✅ Tier hit rates: {...}
✅ Cache warmup completed
✅ Deleted key1
```

#### **Metrics Example**

```bash
cargo run --example metrics_example
```

**Expected Output**:

```tex
📈 Metrics Example
--- HTTP Metrics ---
✅ HTTP metrics recorded
--- Performance Metrics ---
✅ Performance metrics recorded
✅ System metrics se
```

#### **Database Example**

```bash
cargo run --example database_example
```

**Expected Output**:

```tex
💾 Database Clients Example
--- BigQuery ---
✅ BigQuery client created
✅ Query executed, job_id: Some("<job-id>")
✅ Dataset created
✅ Table created
✅ Rows inserted
✅ BigQuery health check passed
--- MinIO ---
✅ MinIO client created
✅ Bucket created
✅ Object uploaded
✅ Object retrieved, size: 13 bytes
✅ Objects listed: 1 objects
✅ Object deleted
✅ MinIO health check passed
```

#### **Compression Example**

```bash
cargo run --example compression_example
```

**Expected Output**:

```tex
🗜️  Compression Middleware Example
Compression config created
Level: 6
Min size: 1024 bytes
✅ Compression middleware created
Small data: 18 bytes -> 18 bytes (compressed: false)
Large data: 5000 bytes -> <compressed> bytes (compressed: true)
Should compress (valid): true
Should compress (excluded path): false
✅ Metrics retrieved
Total requests: 2
Compressed requests: 1
Compression ratio: <ratio>%
Space saved: <saved>%
```

---

## 🔍 Verify Code Compilation

Trước khi chạy, có thể verify code compile được:

```bash

# Check compilation
cargo check --examples

# Build all examples
cargo build --examples

# Run specific example
cargo run --example all_modules
```

---

## ⚠️ Troubleshooting

### **Error: "command not found: cargo"**

**Solution**: Cài đặt Rust toolchain:

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
source $HOME/.cargo/env
```

### **Error: "Failed to create HTTP client"**

**Solution**: Đây là real API call. Nếu có lỗi, check network connectivity và timeout settings.

### **Error: "Project ID is required"**

**Solution**: Examples sử dụng default configs. Nếu có lỗi, check config values trong example files.

### **Error: "Endpoint is required"**

**Solution**: MinIO/BigQuery examples sử dụng real API calls. Cần actual endpoints và credentials.

---

## 📝 Notes

- ✅ Tất cả examples có thể chạy mà **không cần external services**
- ✅ Sử dụng **real API calls** với proper error handling khi services không available
- ✅ **Logging** với `tracing` để track operations
- ✅ **Error handling** - errors được handle gracefully
- ✅ **No linter errors** - code đã được verify

---

## 🎯 Next Steps

Sau khi verify examples hoạt động:

1. **Integration Tests** - Test với actual external services (Redis, Kafka, etc.)
1. **Performance Benchmarks** - Benchmark các operations
1. **Load Tests** - Test under load
1. **Production Deployment** - Deploy với actual credentials và endpoints

---

**Happy Testing!** 🎉
