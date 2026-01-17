# 🦀 **USC PLATFORM SHARED LIBRARY (RUST)**

## 📋 **OVERVIEW**

Shared Rust crate cho USC Platform 23 microservices. Provides common functionality including configuration, database connections, error handling, logging, gRPC utilities, và USC-specific helpers.

## 🎯 **FEATURES**

### **Core Modules**

- ✅ **Config**: Configuration management với environment variables
- ✅ **Database**: ScyllaDB, Redis, ClickHouse, Qdrant, BigQuery, MinIO (direct connections)
- ✅ **Database via gRPC**: Quickwit (via Service-16 Search), InfluxDB (via Service-17 Analytics)
- ✅ **Errors**: Unified error handling với USC-specific error codes
- ✅ **Logging**: Structured logging với correlation IDs
- ✅ **gRPC**: gRPC server/client utilities, interceptors, middleware
- ✅ **Security**: Opaque Token validation, password hashing, encryption
- ✅ **Notifications**: Multi-channel notifications (Email, SMS, Push, In-App, Webhook)
- ✅ **Cache**: Enhanced multi-tier caching (L1/L2/L4) với auto-promotion và warmup
- ✅ **Middleware**: Rate limiting, circuit breaker, retry, timeout, CORS, recovery, compression
- ✅ **Health**: Health checks cho services, databases, và Kafka
- ✅ **Metrics**: HTTP, Kafka, và Performance metrics với Prometheus integration
- ✅ **Tracing**: OpenTelemetry distributed tracing
- ✅ **Constants**: USC platform constants (ports, chain IDs, etc.)
- ✅ **Utils**: Common utilities (validation, formatting, etc.)

## 📁 **STRUCTURE**

```tex
shared/
├── Cargo.toml                    # Rust crate definition
├── README.md                     # This file
├── src/
│   ├── lib.rs                    # Library roo
│   ├── config/                   # Configuration managemen
│   │   ├── mod.rs
│   │   ├── loader.rs
│   │   └── validation.rs
│   ├── database/                 # Database connections
│   │   ├── mod.rs
│   │   ├── redis.rs
│   │   ├── clickhouse.rs
│   │   ├── influxdb.rs
│   │   ├── scylladb.rs
│   │   ├── qdrant.rs
│   │   ├── quickwit.rs
│   │   ├── bigquery.rs
│   │   └── minio.rs
│   ├── notifications/             # Notifications channels
│   │   ├── mod.rs
│   │   ├── channels.rs
│   │   ├── message.rs
│   │   └── delivery.rs
│   ├── cache/                     # Caching system
│   │   ├── mod.rs
│   │   ├── memory.rs
│   │   ├── redis.rs
│   │   └── patterns.rs            # Multi-tier cache
│   ├── middleware/                # Middleware utilities
│   │   ├── mod.rs
│   │   ├── rate_limit.rs
│   │   ├── circuit_breaker.rs
│   │   ├── retry.rs
│   │   ├── timeout.rs
│   │   ├── cors.rs
│   │   ├── recovery.rs
│   │   └── compression.rs
│   ├── health/                    # Health checks
│   │   ├── mod.rs
│   │   ├── checker.rs
│   │   ├── registry.rs
│   │   ├── status.rs
│   │   └── kafka.rs
│   ├── metrics/                   # Prometheus metrics
│   │   ├── mod.rs
│   │   ├── registry.rs
│   │   ├── http.rs
│   │   ├── kafka.rs
│   │   └── performance.rs
│   ├── errors/                   # Error handling
│   │   ├── mod.rs
│   │   ├── codes.rs
│   │   └── types.rs
│   ├── logging/                  # Logging system
│   │   ├── mod.rs
│   │   └── setup.rs
│   ├── grpc/                     # gRPC utilities
│   │   ├── mod.rs
│   │   ├── server.rs
│   │   ├── client.rs
│   │   └── interceptors.rs
│   ├── security/                 # Security utilities
│   │   ├── mod.rs
│   │   ├── opaque token.rs
│   │   ├── password.rs
│   │   └── encryption.rs
│   ├── metrics/                  # Prometheus metrics
│   │   ├── mod.rs
│   │   └── registry.rs
│   ├── tracing/                  # OpenTelemetry tracing
│   │   ├── mod.rs
│   │   └── setup.rs
│   ├── constants/                # USC constants
│   │   ├── mod.rs
│   │   ├── ports.rs
│   │   └── chain.rs
│   └── utils/                    # Common utilities
│       ├── mod.rs
│       ├── validation.rs
│       └── formatting.rs
├── proto/                        # Protocol Buffer definitions
│   ├── health.proto
│   └── common.proto
└── tests/                        # Integration tests
    └── integration/
```

## 🚀 **USAGE**

### **Add to Service Cargo.toml**

```toml
[dependencies]
usc-platform-shared = { path = "../../shared" }
```

### **Example Usage**

```rus
use usc_platform_shared::config::Config;
use usc_platform_shared::database::ScyllaDBPool;
use usc_platform_shared::errors::Error;
use usc_platform_shared::logging::setup_logging;
use usc_platform_shared::cache::patterns::EnhancedMultiTierCache;
use usc_platform_shared::notifications::NotificationChannelService;

#[tokio::main]
async fn main() -> Result<(), Error> {
    // Setup logging
    setup_logging()?;

    // Load configuration
    let config = Config::load()?;

    // Connect to database
    let pool = ScyllaDBPool::new(&config.database.nodes.join(","), &config.database.keyspace).await?;

    // Setup enhanced multi-tier cache
    let cache_config = EnhancedMultiTierConfig::default();
    let cache = EnhancedMultiTierCache::new("redis://localhost:6379", cache_config)?;

    // Setup notifications
    let mut notifications = NotificationChannelService::new("email".to_string());
    // Register providers...

    Ok(())
}
```

## 📊 **MODULES**

### **Config Module**

- Environment-based configuration loading
- Validation và type safety
- Default values cho all services

### **Database Module**

- Connection pooling
- Health checks
- Retry logic với exponential backoff
- Transaction managemen
- **BigQuery**: Real Google Cloud BigQuery REST API v2 calls
- **MinIO**: Real S3-compatible REST API với S3 Signature v4 authentication
- **ScyllaDB**: Real ScyllaDB connection với scylla crate
- **Quickwit**: Connection via Service-16 Search gRPC API
- **InfluxDB**: Connection via Service-17 Analytics gRPC API

### **Errors Module**

- Unified error types
- USC-specific error codes
- Error conversion utilities

### **Logging Module**

- Structured JSON logging
- Correlation ID tracking
- Log levels và filtering

### **gRPC Module**

- Server setup utilities
- Client connection managemen
- Interceptors (auth, logging, metrics)
- Middleware stack

### **Security Module**

- Opaque Token generation và validation
- Password hashing (Argon2id)
- Encryption utilities

### **Notifications Module**

- Multi-channel support (Email, SMS, Push, In-App, Webhook)
- Provider abstraction với trait-based design
- Delivery tracking và retry logic
- Batch notifications
- **Email**: Real email sending via lettre crate (SMTP/SendGrid/SES)

### **Cache Module**

- Enhanced multi-tier cache (L1: Memory, L2: Redis, L4: CDN/Database)
- Auto-promotion giữa tiers
- Cache warmup functionality
- Health monitoring per tier
- Performance metrics

### **Middleware Module**

- Rate limiting (token bucket, sliding window)
- Circuit breaker pattern
- Retry logic với exponential backoff
- Request timeout handling
- CORS suppor
- Panic recovery
- Gzip compression với configurable levels

### **Health Module**

- Service health checks
- Database health checks
- Kafka health checks (connection, topic, producer, consumer) - Real rdkafka API calls
- Quickwit health checks (via Service-16 Search gRPC) - Real gRPC connection checks
- InfluxDB health checks (via Service-17 Analytics gRPC) - Real gRPC connection checks
- Health registry và status tracking

### **Metrics Module**

- HTTP metrics (requests, responses, errors)
- Kafka metrics (producer, consumer, connection, topic)
- Performance metrics (latency, cache, database, system)
- Prometheus integration
- Custom metric helpers

### **Tracing Module**

- OpenTelemetry setup với real SdkTracerProvider
- OTLP exporter với Tonic (gRPC) transport - Full implementation
- Distributed tracing
- Span managemen

## 🎯 **USC-SPECIFIC FEATURES**

- **Chain ID**: usc-1
- **Port Constants**: 8001-8022 (services), 9001-9022 (metrics)
- **Error Codes**: USC-specific error codes cho all services
- **Blockchain Integration**: USC token utilities
- **Reward Integration**: Reward event helpers

## 📝 **FILE SIZE LIMIT**

- Split large modules into sub-modules
- Use `mod.rs` for module organization

## ✅ **REQUIREMENTS**

- Rust edition 2021
- Latest stable Rus
- All dependencies compatible với Rust 1.70+

## 🎯 Shared library ensures consistency across all 23 USC Rust services
