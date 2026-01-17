# 📚 Examples - Shared Library Modules

Các example files để test và demo tất cả các modules trong shared library.

## 🚀 Chạy Examples

### **1. Test Tất Cả Modules**

```bash
cargo run --example all_modules
```

Demo tất cả modules mới được port từ Go:

- Notifications
- Compression
- BigQuery
- MinIO
- Kafka Health Check
- HTTP Metrics
- Performance Metrics
- Enhanced Multi-Tier Cache

---

### **2. Notifications Example**

```bash
cargo run --example notifications_example
```

Demo:

- Tạo NotificationMessage
- Tạo NotificationDelivery
- Serialize/Deserialize
- NotificationChannelService

---

### **3. Enhanced Multi-Tier Cache Example**

```bash
cargo run --example cache_example
```

Demo:

- Tạo cache configuration
- Set/Get values
- Health check
- Performance repor
- Tier hit rates
- Cache warmup

---

### **5. Metrics Example**

```bash
cargo run --example metrics_example
```

Demo:

- HTTP Metrics (requests, responses, errors)
- Performance Metrics (latency, cache, DB queries, system metrics)

---

### **6. Database Clients Example**

```bash
cargo run --example database_example
```

Demo:

- BigQuery: query, create dataset/table, insert rows
- MinIO: create bucket, put/get/delete objects, list objects

---

### **7. Compression Middleware Example**

```bash
cargo run --example compression_example
```

Demo:

- Compression config
- Compress data (small vs large)
- Should compress logic
- Compression metrics

---

## 📋 Requirements

Tất cả examples sử dụng **real API calls** (không còn simulated operations).

Để test với actual services:

1. **Redis** - Cho cache examples (optional, sẽ skip nếu không có)
1. **Kafka** - Cho Kafka health check (optional, sẽ skip nếu không có)
1. **BigQuery** - Cho BigQuery examples (cần Google Cloud credentials)
1. **MinIO** - Cho MinIO examples (cần MinIO server)
1. **Service-16 Search** - Cho Quickwit health check (optional)
1. **Service-17 Analytics** - Cho InfluxDB health check (optional)

---

## 🎯 Expected Outpu

Mỗi example sẽ:

- ✅ Tạo instances của modules
- ✅ Thực hiện các operations
- ✅ Log kết quả với `tracing`
- ✅ Không panic (nếu có lỗi sẽ được handle gracefully)

---

## 📝 Notes

- Tất cả examples sử dụng `tracing` cho logging
- Examples sử dụng **real API calls** (BigQuery REST API, MinIO S3 API, etc.)
- Một số operations có thể fail nếu services không available (expected behavior)
- Để test với real services, cần configure credentials và endpoints:
  - BigQuery: Set `GOOGLE_APPLICATION_CREDENTIALS` hoặc implement service account auth
  - MinIO: Start MinIO server tại `localhost:9000` với default credentials
  - Redis: Start Redis server tại `localhost:6379` (optional)
  - Kafka: Start Kafka broker tại `localhost:9092` (optional)

---

## 🔧 Troubleshooting

### **Error: "Failed to create HTTP client"**

- Check network connectivity
- Verify timeout settings

### **Error: "Project ID is required"**

- Ensure config values are set correctly

### **Error: "Endpoint is required"**

- Check MinIO/BigQuery configuration

---

**Happy Testing!** 🎉
