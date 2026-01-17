//! Kafka Messaging Service - Main Entry Point
//!
//! SERVICE-22: Enterprise event streaming & message processing
//!
//! ## Service Overview
//!
//! The Kafka Messaging service provides:
//! - 7 gRPC-based Kafka messaging services
//! - Opaque Token authentication with rate limiting
//! - Prometheus metrics and structured logging
//! - Health checks and gRPC reflection
//! - High-performance connection pooling
//! - Event-driven architecture for USC platform
//!
//! ## Responsibilities
//!
//! - Schema Registry: Schema management and validation
//! - Topic Management: Topic creation and configuration
//! - Message Publishing: Produce messages to topics
//! - Message Consumption: Consume messages from topics
//! - Stream Processing: Real-time stream processing pipelines
//! - Monitoring: Health checks, metrics collection
//! - Consumer Group Management: Offset management, rebalancing
//!
//! ## Performance Targets
//!
//! - Throughput: >100K messages/second
//! - Latency: <50ms message processing
//! - Availability: >99.9% uptime
//! - Concurrent connections: 10,000+
//!
//! ## Ports
//!
//! - gRPC: 8022
//! - Metrics: 9022
//!
//! ## Environment Variables
//!
//! - `OPAQUE_TOKEN_SECRET`: Opaque Token signing key (required in production, ≥32 chars)
//! - `RUST_LOG`: Logging level (default: info)
//! - `OTEL_EXPORTER_OTLP_ENDPOINT`: OpenTelemetry collector endpoint
//!
//! ## Startup Sequence
//!
//! 1. Setup logging and tracing
//! 2. Load configuration
//! 3. Initialize infrastructure (metrics, rate limiter, Opaque Token validator)
//! 4. Create application container
//! 5. Build application with all handlers
//! 6. Start gRPC server (background task)
//! 7. Listen for shutdown signal (Ctrl+C)
//! 8. Graceful shutdown

use service_22_kafka_messaging::application::container::Container;
use service_22_kafka_messaging::infrastructure::{setup_logging, setup_tracing};

#[tokio::main]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    // Step 1: Setup logging from shared library
    setup_logging("service_22_kafka_messaging")
        .map_err(|e| format!("Failed to setup logging: {}", e))?;

    // Step 2: Setup OpenTelemetry tracing from shared library
    setup_tracing("service_22_kafka_messaging")
        .map_err(|e| format!("Failed to setup tracing: {}", e))?;

    tracing::info!("═══════════════════════════════════════════════════════════════");
    tracing::info!("SERVICE-22: Kafka Messaging Service");
    tracing::info!("═══════════════════════════════════════════════════════════════");
    tracing::info!("9 gRPC services | Tonic 0.12 + Prost 0.13 | Opaque Token Auth + Rate Limiting");
    tracing::info!("gRPC: 8022 | Metrics: 9022 | Max Concurrency: 10,000 requests");
    tracing::info!("═══════════════════════════════════════════════════════════════");

    // Step 3: Initialize infrastructure container (loads config internally)
    // Note: Container::new() loads config from shared library
    let container = Container::new()
        .await
        .map_err(|e| format!("Failed to create container: {}", e))?;
    tracing::info!("✓ Infrastructure initialized (config loaded)");

    // Step 4: Build application with all handlers
    let app = container
        .build_application()
        .await
        .map_err(|e| format!("Failed to build application: {}", e))?;
    tracing::info!("✓ Application built with 9 Kafka services");

    // Step 5: Start gRPC server (non-blocking, spawned in background)
    app.start()
        .await
        .map_err(|e| format!("Failed to start server: {}", e))?;
    tracing::info!("✓ gRPC server spawned");

    tracing::info!("═══════════════════════════════════════════════════════════════");
    tracing::info!("Kafka Messaging service started successfully!");
    tracing::info!("Listening on 0.0.0.0:8022 for gRPC connections (all interfaces)");
    tracing::info!("gRPC Reflection: Available for debugging (proto files for production)");
    tracing::info!("Press Ctrl+C to shutdown gracefully");
    tracing::info!("═══════════════════════════════════════════════════════════════");

    // Step 6: Wait for shutdown signal (Ctrl+C)
    tokio::signal::ctrl_c()
        .await
        .map_err(|e| format!("Failed to wait for shutdown signal: {}", e))?;

    tracing::info!("═══════════════════════════════════════════════════════════════");
    tracing::info!("Shutdown signal received, gracefully shutting down...");
    tracing::info!("═══════════════════════════════════════════════════════════════");

    // Step 7: Graceful shutdown
    app.stop()
        .await
        .map_err(|e| format!("Failed to stop server: {}", e))?;

    tracing::info!("✓ Kafka Messaging service stopped successfully");

    Ok(())
}
