# USC Shared Library - Copilot Instructions

## Overview

Central shared Rust library providing common functionality for all 23 services.

## Structure

```tex
shared/
├── Cargo.toml
├── src/
│   ├── lib.rs
│   ├── api/               // gRPC utilities
│   ├── caching/           // Redis abstraction
│   ├── crypto/            // Encryption, signatures
│   ├── database/          // PostgreSQL utilities
│   ├── errors/            // Error types
│   ├── models/            // Shared domain models
│   ├── telemetry/         // Logging, tracing, metrics
│   ├── utils/             // Common utilities
│   └── validation/        // Input validation
├── proto/                 // Protobuf definitions
└── tests/
```

## Key Modules

### Error Handling

```rus
use thiserror::Error;

#[derive(Error, Debug)]
pub enum SharedError {
    #[error("Database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("Cache error: {0}")]
    Cache(#[from] redis::RedisError),
    #[error("Validation error: {0}")]
    Validation(String),
    #[error("Not found: {0}")]
    NotFound(String),
}
```

### Caching

```rus
pub struct Cache {
    client: redis::Client,
}

impl Cache {
    pub async fn get<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>>;
    pub async fn set<T: Serialize>(&self, key: &str, value: &T, ttl: Duration) -> Result<()>;
    pub async fn delete(&self, key: &str) -> Result<()>;
    pub async fn exists(&self, key: &str) -> Result<bool>;
}
```

### Database

```rus
pub struct DatabasePool {
    pool: PgPool,
}

impl DatabasePool {
    pub async fn connect(url: &str) -> Result<Self>;
    pub async fn transaction<F, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&mut Transaction<'_, Postgres>) -> BoxFuture<'_, Result<T>>;
}
```

### Telemetry

```rus
pub fn init_tracing(service_name: &str) {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_span_events(FmtSpan::CLOSE)
        .json()
        .init();
}

pub fn init_metrics(port: u16) -> Result<()>;
```

### Validation

```rus
use validator::Validate;

#[derive(Validate)]
pub struct UserInput {
    #[validate(email)]
    pub email: String,
    #[validate(length(min = 8))]
    pub password: String,
}

pub fn validate<T: Validate>(input: &T) -> Result<()> {
    input.validate().map_err(|e| SharedError::Validation(e.to_string()))
}
```

### gRPC Clien

```rus
pub struct GrpcClient<T> {
    client: T,
    config: ClientConfig,
}

impl<T> GrpcClient<T> {
    pub fn with_retry(mut self, attempts: u32) -> Self;
    pub fn with_timeout(mut self, timeout: Duration) -> Self;
    pub fn with_circuit_breaker(mut self, config: CircuitBreakerConfig) -> Self;
}
```

## Usage in Services

### Cargo.toml

```toml
[dependencies]
usc-platform-shared = { path = "../../shared" }
```

### Example

```rus
use usc_platform_shared::{
    caching::Cache,
    database::DatabasePool,
    errors::SharedError,
    telemetry,
    validation::validate,
};

#[tokio::main]
async fn main() -> Result<(), SharedError> {
    telemetry::init_tracing("service-01");

    let db = DatabasePool::connect(&config.database_url).await?;
    let cache = Cache::connect(&config.redis_url).await?;

    // Use shared utilities...
    Ok(())
}
```

## Protobuf

Proto files in `proto/` directory. Generate with:

```bash
cargo build --features proto-gen
```

## Testing

```rus
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_cache_operations() {
        let cache = Cache::new_test().await;
        cache.set("key", &"value", Duration::from_secs(60)).await.unwrap();
        let result: Option<String> = cache.get("key").await.unwrap();
        assert_eq!(result, Some("value".to_string()));
    }
}
```

## Checklis

- [ ] Use SharedError for errors
- [ ] Use telemetry macros
- [ ] Validate all inputs
- [ ] Cache appropriately
- [ ] Add comprehensive tests
