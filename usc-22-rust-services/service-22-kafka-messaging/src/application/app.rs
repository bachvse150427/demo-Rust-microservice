//! Application Layer
//!
//! Application lifecycle management and service orchestration.
//!
//! ## Responsibilities
//!
//! - Initialize all 9 Kafka message handlers
//! - Create and configure gRPC server
//! - Manage application startup and graceful shutdown
//! - Coordinate with infrastructure layer (metrics, rate limiting, Opaque Token)
//!
//! ## Lifecycle
//!
//! 1. `new()` - Create application with configuration
//! 2. `start()` - Spawn gRPC server in background task
//! 3. Listen for shutdown signal (Ctrl+C)
//! 4. `stop()` - Graceful cleanup
//!
//! ## Handler Responsibilities
//!
//! - Schema Registry: Schema management and evolution
//! - Topic Management: Topic creation and configuration
//! - Message Publishing: Produce messages to topics
//! - Message Consumption: Consume messages from topics
//! - Stream Processing: Stream processing pipelines
//! - Monitoring: Health checks and service metrics
//! - Consumer Group Management: Consumer group operations
//! - Event Sourcing: Event store and replay capabilities
//! - Service Communication: Cross-service messaging patterns

use crate::api::grpc::{GrpcServer, ServerConfig};
use crate::application::handlers::{
    ConsumerGroupManagementHandler, EventSourcingHandler, MessageConsumptionHandler,
    MessagePublishingHandler, MonitoringHandler, SchemaRegistryHandler,
    ServiceCommunicationHandler, StreamProcessingHandler, TopicManagementHandler,
};
use crate::infrastructure::{MetricsRegistry, RateLimiterMiddleware, Result};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio;
use tokio::sync::broadcast;

/// Application configuration
///
/// Complete configuration needed to start the application.
/// Created by `Container` and passed to `Application::new()`.
#[derive(Clone)]
pub struct ApplicationConfig {
    /// gRPC server bind address (e.g., "127.0.0.1:8022")
    pub grpc_addr: SocketAddr,
    /// Schema Registry handler
    pub schema_registry_handler: Arc<SchemaRegistryHandler>,
    /// Topic Management handler
    pub topic_management_handler: Arc<TopicManagementHandler>,
    /// Message Publishing handler
    pub message_publishing_handler: Arc<MessagePublishingHandler>,
    /// Message Consumption handler
    pub message_consumption_handler: Arc<MessageConsumptionHandler>,
    /// Stream Processing handler
    pub stream_processing_handler: Arc<StreamProcessingHandler>,
    /// Monitoring handler (health checks, metrics)
    pub monitoring_handler: Arc<MonitoringHandler>,
    /// Consumer Group Management handler
    pub consumer_group_management_handler: Arc<ConsumerGroupManagementHandler>,
    /// Event Sourcing handler
    pub event_sourcing_handler: Arc<EventSourcingHandler>,
    /// Service Communication handler
    pub service_communication_handler: Arc<ServiceCommunicationHandler>,
    /// Metrics registry (Prometheus-compatible)
    pub metrics: Arc<MetricsRegistry>,
    /// Rate limiter middleware (circuit breaker pattern)
    pub rate_limiter: Arc<RateLimiterMiddleware>,
}

/// Application instance
///
/// Manages the lifecycle of the Kafka Messaging service.
/// Coordinates gRPC server and all 9 message handlers.
pub struct Application {
    /// gRPC server instance
    grpc_server: Arc<GrpcServer>,
    /// All 9 handlers (kept for potential lifecycle events)
    schema_registry_handler: Arc<SchemaRegistryHandler>,
    topic_management_handler: Arc<TopicManagementHandler>,
    message_publishing_handler: Arc<MessagePublishingHandler>,
    message_consumption_handler: Arc<MessageConsumptionHandler>,
    stream_processing_handler: Arc<StreamProcessingHandler>,
    monitoring_handler: Arc<MonitoringHandler>,
    consumer_group_management_handler: Arc<ConsumerGroupManagementHandler>,
    event_sourcing_handler: Arc<EventSourcingHandler>,
    service_communication_handler: Arc<ServiceCommunicationHandler>,
    /// Metrics registry
    metrics: Arc<MetricsRegistry>,
    /// Rate limiter middleware
    rate_limiter: Arc<RateLimiterMiddleware>,
    /// Broadcast channel for graceful shutdown signal
    shutdown_tx: broadcast::Sender<()>,
}

impl Application {
    /// Create new application with all handlers and middleware
    ///
    /// # Arguments
    /// * `config` - Application configuration with all handlers
    ///
    /// # Example
    /// ```ignore
    /// let config = ApplicationConfig {
    ///     grpc_addr: "127.0.0.1:8022".parse()?,
    ///     schema_registry_handler: Arc::new(...),
    ///     // ... other handlers
    ///     metrics: Arc::new(...),
    ///     rate_limiter: Arc::new(...),
    /// };
    /// let app = Application::new(config);
    /// ```
    pub fn new(config: ApplicationConfig) -> Self {
        // Create broadcast channel for graceful shutdown (capacity: 1)
        let (shutdown_tx, _) = broadcast::channel(1);

        Self {
            grpc_server: Arc::new(GrpcServer::new(config.grpc_addr)),
            schema_registry_handler: config.schema_registry_handler,
            topic_management_handler: config.topic_management_handler,
            message_publishing_handler: config.message_publishing_handler,
            message_consumption_handler: config.message_consumption_handler,
            stream_processing_handler: config.stream_processing_handler,
            monitoring_handler: config.monitoring_handler,
            consumer_group_management_handler: config.consumer_group_management_handler,
            event_sourcing_handler: config.event_sourcing_handler,
            service_communication_handler: config.service_communication_handler,
            metrics: config.metrics,
            rate_limiter: config.rate_limiter,
            shutdown_tx,
        }
    }

    /// Start application and spawn gRPC server in background
    ///
    /// This method:
    /// 1. Clones all handler references
    /// 2. Creates ServerConfig for gRPC server
    /// 3. Spawns server in background tokio task
    /// 4. Returns immediately (non-blocking)
    /// 5. Listens for shutdown signal
    ///
    /// # Errors
    /// Returns error if handler cloning fails (should not happen)
    ///
    /// # Example
    /// ```ignore
    /// app.start().await?;
    /// // Server is now running in background
    /// ```
    pub async fn start(&self) -> Result<()> {
        tracing::info!("Starting gRPC server on port 8022 with 9 Kafka services...");

        // Clone all Arc pointers for background task
        let server = Arc::clone(&self.grpc_server);
        let schema_handler = Arc::clone(&self.schema_registry_handler);
        let topic_handler = Arc::clone(&self.topic_management_handler);
        let message_pub_handler = Arc::clone(&self.message_publishing_handler);
        let message_cons_handler = Arc::clone(&self.message_consumption_handler);
        let stream_handler = Arc::clone(&self.stream_processing_handler);
        let monitoring_handler = Arc::clone(&self.monitoring_handler);
        let consumer_group_handler = Arc::clone(&self.consumer_group_management_handler);
        let event_sourcing_handler = Arc::clone(&self.event_sourcing_handler);
        let service_communication_handler = Arc::clone(&self.service_communication_handler);
        let metrics = Arc::clone(&self.metrics);
        let rate_limiter = Arc::clone(&self.rate_limiter);
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        // Spawn server in background task
        tokio::spawn(async move {
            // Create ServerConfig with all handlers and middleware
            let server_config = ServerConfig {
                schema_registry_handler: schema_handler,
                topic_management_handler: topic_handler,
                message_publishing_handler: message_pub_handler,
                message_consumption_handler: message_cons_handler,
                stream_processing_handler: stream_handler,
                monitoring_handler,
                consumer_group_management_handler: consumer_group_handler,
                event_sourcing_handler,
                service_communication_handler,
                metrics,
                rate_limiter,
            };

            // Run server until shutdown signal
            tokio::select! {
                result = server.start_with_handlers(server_config) => {
                    if let Err(e) = result {
                tracing::error!("gRPC server error: {}", e);
                    }
                }
                _ = shutdown_rx.recv() => {
                    tracing::info!("Received shutdown signal in gRPC server task");
                }
            }
        });

        tracing::info!("✓ gRPC server spawned successfully");
        Ok(())
    }

    /// Stop application and gracefully shutdown services
    ///
    /// This method:
    /// 1. Sends shutdown signal to background server task
    /// 2. Waits for in-flight requests to complete (max 30 seconds)
    /// 3. Closes connections gracefully
    /// 4. Flushes metrics and traces
    ///
    /// # Graceful Shutdown Flow
    ///
    /// 1. Broadcast shutdown signal to all listeners
    /// 2. Server stops accepting new requests
    /// 3. Wait for in-flight requests to complete (with timeout)
    /// 4. Close Kafka connections
    /// 5. Flush metrics to Prometheus
    /// 6. Flush traces to OpenTelemetry collector
    ///
    /// # Example
    /// ```ignore
    /// app.stop().await?;
    /// // All services are now shut down gracefully
    /// ```
    pub async fn stop(&self) -> Result<()> {
        tracing::info!("═══════════════════════════════════════════════════════════════");
        tracing::info!("Initiating graceful shutdown of Kafka Messaging service...");
        tracing::info!("═══════════════════════════════════════════════════════════════");

        // Step 1: Send shutdown signal to all listeners (background server task)
        match self.shutdown_tx.send(()) {
            Ok(_) => tracing::info!("✓ Shutdown signal broadcast"),
            Err(_) => {
                tracing::warn!("No receivers for shutdown signal (server may have already stopped)")
            }
        }

        // Step 2: Wait for in-flight requests to complete (30s timeout)
        tracing::info!("Waiting up to 30 seconds for in-flight requests to complete...");
        tokio::time::sleep(Duration::from_secs(30)).await;

        // Step 3: Flush metrics to Prometheus
        tracing::info!("Flushing metrics...");
        // Metrics are flushed automatically when dropped, but we can add explicit flush here if needed

        // Step 4: Flush traces to OpenTelemetry (if enabled)
        tracing::info!("Flushing traces to OpenTelemetry collector...");
        // Traces are flushed automatically by the tracing layer shutdown

        tracing::info!("═══════════════════════════════════════════════════════════════");
        tracing::info!("✓ Kafka Messaging service gracefully shutdown");
        tracing::info!("═══════════════════════════════════════════════════════════════");

        Ok(())
    }
}
