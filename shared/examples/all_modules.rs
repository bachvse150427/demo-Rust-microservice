//! Example: Test tất cả modules trong shared library
//!
//! Chạy: cargo run --example all_modules

use std::time::Duration;
use tracing::info;
use usc_platform_shared::{
    cache::patterns::{EnhancedMultiTierCache, EnhancedMultiTierConfig},
    database::{BigQueryClient, BigQueryConfig},
    errors::Result,
    health::{
        influxdb::InfluxDBHealthChecker, kafka::KafkaConnectionChecker,
        quickwit::QuickwitHealthChecker, HealthChecker,
    },
    metrics::{HTTPMetrics, PerformanceMetrics},
    middleware::compression::{CompressionConfig, CompressionMiddleware},
    notifications::{NotificationChannelService, NotificationDelivery, NotificationMessage},
    payments::{PayPalClient, PayPalConfig, StripeClient, StripeConfig},
    storage::{MinIOClient, MinIOConfig},
};

#[tokio::main]
async fn main() -> Result<()> {
    // Setup logging
    tracing_subscriber::fmt::init();

    info!("🚀 Starting all modules test...");

    // Test 2: Notifications
    test_notifications().await?;

    // Test 3: Compression Middleware
    test_compression().await?;

    // Test 4: BigQuery
    test_bigquery().await?;

    // Test 5: MinIO
    test_minio().await?;

    // Test 6: Kafka Health Check
    test_kafka_health().await?;

    // Test 7: Quickwit Health Check
    test_quickwit_health().await?;

    // Test 8: InfluxDB Health Check
    test_influxdb_health().await?;

    // Test 9: HTTP Metrics
    test_http_metrics().await?;

    // Test 10: Performance Metrics
    test_performance_metrics().await?;

    // Test 11: Enhanced Multi-Tier Cache
    test_cache().await?;

    // Test 12: Payments (Stripe & PayPal)
    test_payments().await?;

    info!("✅ All modules test completed successfully!");

    Ok(())
}

async fn test_notifications() -> Result<()> {
    info!("📧 Testing Notifications...");

    // Test NotificationMessage
    let message = NotificationMessage::new(
        "msg-1".to_string(),
        "user-1".to_string(),
        "email".to_string(),
        "Test Title".to_string(),
        "Test Content".to_string(),
        "user@example.com".to_string(),
    )
    .with_subject("Test Subject".to_string());

    info!("✅ NotificationMessage created: {}", message.id);

    // Test NotificationDelivery
    let delivery = NotificationDelivery::new("msg-1".to_string(), "email".to_string())
        .mark_sent(Some("provider-123".to_string()));

    info!("✅ NotificationDelivery created: {}", delivery.id);

    // Test NotificationChannelService
    let _service = NotificationChannelService::new("email".to_string());
    info!("✅ NotificationChannelService created");

    Ok(())
}

async fn test_compression() -> Result<()> {
    info!("🗜️  Testing Compression Middleware...");

    let config = CompressionConfig::default();
    let middleware = CompressionMiddleware::new(config);

    // Test compression
    let _data = b"This is a test string that should be compressed when it's long enough";
    let large_data: Vec<u8> = (0..2000).map(|i| (i % 256) as u8).collect();

    let result = middleware.compress(&large_data)?;
    info!(
        "✅ Compression: {} bytes -> {} bytes",
        large_data.len(),
        result.len()
    );

    Ok(())
}

async fn test_bigquery() -> Result<()> {
    info!("📊 Testing BigQuery...");

    let config = BigQueryConfig {
        project_id: "test-project".to_string(),
        dataset_id: "test-dataset".to_string(),
        credentials_path: None,
        location: Some("US".to_string()),
        timeout: Duration::from_secs(30),
    };

    let mut client = BigQueryClient::new(config)?;
    info!("✅ BigQuery client created");

    // Test query (real API call)
    let result = client.query("SELECT 1").await?;
    info!("✅ BigQuery query executed, job_id: {:?}", result.job_id);

    Ok(())
}

async fn test_minio() -> Result<()> {
    info!("📦 Testing MinIO...");

    let config = MinIOConfig {
        endpoint: "localhost:9000".to_string(),
        access_key: "minioadmin".to_string(),
        secret_key: "minioadmin".to_string(),
        region: None,
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let client = MinIOClient::new(config)?;
    info!("✅ MinIO client created");

    // Test put object (real API call)
    let data = b"test data";
    client
        .put_object("test-bucket", "test-object", data)
        .await?;
    info!("✅ MinIO put_object executed");

    Ok(())
}

async fn test_kafka_health() -> Result<()> {
    info!("🔍 Testing Kafka Health Check...");

    let checker = KafkaConnectionChecker::new("test-kafka", vec!["localhost:9092".to_string()]);

    info!("✅ KafkaConnectionChecker created: {}", checker.name());

    // Note: Actual health check requires Kafka broker
    // let result = checker.check().await;
    // info!("Kafka health check result: {:?}", result.is_healthy());

    Ok(())
}

async fn test_quickwit_health() -> Result<()> {
    info!("🔍 Testing Quickwit Health Check...");

    let checker = QuickwitHealthChecker::new("test-quickwit", "http://localhost:8016");

    info!("✅ QuickwitHealthChecker created: {}", checker.name());

    // Note: Actual health check requires Service-16 Search running
    // let result = checker.check().await;
    // info!("Quickwit health check result: {:?}", result.is_healthy());

    Ok(())
}

async fn test_influxdb_health() -> Result<()> {
    info!("🔍 Testing InfluxDB Health Check...");

    let checker = InfluxDBHealthChecker::new("test-influxdb", "http://localhost:8017");

    info!("✅ InfluxDBHealthChecker created: {}", checker.name());

    // Note: Actual health check requires Service-17 Analytics running
    // let result = checker.check().await;
    // info!("InfluxDB health check result: {:?}", result.is_healthy());

    Ok(())
}

async fn test_http_metrics() -> Result<()> {
    info!("📈 Testing HTTP Metrics...");

    let metrics = HTTPMetrics::new("test-service").map_err(|e| {
        usc_platform_shared::errors::Error::new(
            usc_platform_shared::errors::ErrorCode::InternalError,
            &format!("Failed to create HTTP metrics: {}", e),
        )
    })?;

    metrics.record_request("GET", "/api/test");
    metrics.record_response("GET", "/api/test", 200, Duration::from_millis(100), 1024);

    info!("✅ HTTP metrics recorded");

    Ok(())
}

async fn test_performance_metrics() -> Result<()> {
    info!("⚡ Testing Performance Metrics...");

    let metrics = PerformanceMetrics::new("test-service").map_err(|e| {
        usc_platform_shared::errors::Error::new(
            usc_platform_shared::errors::ErrorCode::InternalError,
            &format!("Failed to create performance metrics: {}", e),
        )
    })?;

    metrics.record_request("GET", "/api/test", Duration::from_millis(100), false);
    metrics.record_cache_operation(true);
    metrics.record_database_query("SELECT", Duration::from_millis(50));

    info!("✅ Performance metrics recorded");

    Ok(())
}

async fn test_cache() -> Result<()> {
    info!("💾 Testing Enhanced Multi-Tier Cache...");

    let config = EnhancedMultiTierConfig::default();
    // Note: In production, use actual Redis URL
    // Skip cache test if Redis is not available
    match EnhancedMultiTierCache::new("redis://localhost:6379", config) {
        Ok(cache) => {
            info!("✅ EnhancedMultiTierCache created");

            // Test set/get (may fail if Redis not running)
            if let Err(e) = cache
                .set("test-key", "test-value", Duration::from_secs(60))
                .await
            {
                info!("⚠️  Cache set failed (Redis may not be running): {}", e);
            } else {
                info!("✅ Cache set executed");
            }

            if let Ok(value) = cache.get("test-key").await {
                info!("✅ Cache get executed, value: {:?}", value);
            }

            // Test health check
            if let Ok(health) = cache.health_check().await {
                info!("✅ Cache health check: {:?}", health);
            }
        }
        Err(e) => {
            info!(
                "⚠️  Cache creation failed (Redis may not be running): {}",
                e
            );
            info!("ℹ️  This is expected if Redis is not running. Cache test skipped.");
        }
    }

    Ok(())
}

async fn test_payments() -> Result<()> {
    info!("💳 Testing Payments (Stripe & PayPal)...");

    // Test Stripe
    let stripe_config = StripeConfig {
        secret_key: "sk_test_...".to_string(),
        publishable_key: Some("pk_test_...".to_string()),
        webhook_secret: Some("whsec_...".to_string()),
        timeout: Duration::from_secs(30),
        api_version: "2024-11-20.acacia".to_string(),
    };

    match StripeClient::new(stripe_config) {
        Ok(_stripe) => {
            info!("✅ Stripe client created");
            // Note: Actual API calls require valid API keys
            // let payment_intent = _stripe.create_payment_intent(1000, "usd", None, None).await?;
            // info!("✅ Payment intent created: {}", payment_intent.id);
        }
        Err(e) => {
            info!("⚠️  Stripe client creation failed: {}", e);
        }
    }

    // Test PayPal
    let paypal_config = PayPalConfig {
        client_id: "test_client_id".to_string(),
        client_secret: "test_client_secret".to_string(),
        mode: "sandbox".to_string(),
        timeout: Duration::from_secs(30),
    };

    match PayPalClient::new(paypal_config) {
        Ok(_paypal) => {
            info!("✅ PayPal client created");
            // Note: Actual API calls require valid credentials
            // let order = _paypal.create_order(10.0, "USD", "https://return", "https://cancel").await?;
            // info!("✅ PayPal order created: {}", order.id);
        }
        Err(e) => {
            info!("⚠️  PayPal client creation failed: {}", e);
        }
    }

    Ok(())
}
