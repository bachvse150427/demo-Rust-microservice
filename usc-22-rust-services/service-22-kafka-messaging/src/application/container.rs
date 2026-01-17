//! Dependency Injection Container
//!
//! Manages all dependencies and their lifecycle using Porto pattern.
//!
//! ## Responsibilities
//!
//! 1. Initialize infrastructure (ScyllaDB, Redis, Kafka, Schema Registry)
//! 2. Create repositories (data access layer)
//! 3. Create business services (logic layer)
//! 4. Create handlers (API layer)
//! 5. Build application with all dependencies
//! 6. Register health checks
//!
//! ## Lifecycle Flow
//!
//! Container::new() → Infrastructure init → Repositories → Services → Handlers → Container
//!                                          ↓
//!                    build_application() → ApplicationConfig → Application

use crate::application::{
    app::{Application, ApplicationConfig},
    business::{
        ConsumerGroupManagementService, EventSourcingService, MessageConsumptionService,
        MessagePublishingService, MonitoringService, SchemaRegistryService,
        ServiceCommunicationService, StreamProcessingService, TopicManagementService,
    },
    handlers::{
        ConsumerGroupManagementHandler, EventSourcingHandler, MessageConsumptionHandler,
        MessagePublishingHandler, MonitoringHandler, SchemaRegistryHandler,
        ServiceCommunicationHandler, StreamProcessingHandler, TopicManagementHandler,
    },
    repository::{
        ConsumerGroupManagementRepository, DLQMessageRepository, EventSourcingRepository,
        MessageConsumptionRepository, MessagePublishingRepository, MonitoringRepository,
        SchemaRegistryRepository, ServiceCommunicationRepository, StreamProcessingRepository,
        TopicManagementRepository,
    },
};
use crate::infrastructure::config::load_config;
use crate::infrastructure::{
    get_producer, EnhancedMultiTierCache, EnhancedMultiTierConfig, Error, KafkaAdmin,
    KafkaProducer, KafkaSchemaRegistry, MetricsRegistry, OpaqueTokenManager, RateLimiterMiddleware,
    RedisPool, Result, ScyllaDBPool,
};
use std::net::SocketAddr;
use std::sync::Arc;
use tracing::{info, warn};

/// All repository instances for the DI container
pub struct Repositories {
    pub schema_registry: Arc<SchemaRegistryRepository>,
    pub topic_management: Arc<TopicManagementRepository>,
    pub message_publishing: Arc<MessagePublishingRepository>,
    pub message_consumption: Arc<MessageConsumptionRepository>,
    pub stream_processing: Arc<StreamProcessingRepository>,
    pub monitoring: Arc<MonitoringRepository>,
    pub consumer_group_management: Arc<ConsumerGroupManagementRepository>,
    pub event_sourcing: Arc<EventSourcingRepository>,
    pub service_communication: Arc<ServiceCommunicationRepository>,
}

/// All service instances for the DI container
pub struct Services {
    pub schema_registry: Arc<SchemaRegistryService>,
    pub topic_management: Arc<TopicManagementService>,
    pub message_publishing: Arc<MessagePublishingService>,
    pub message_consumption: Arc<MessageConsumptionService>,
    pub stream_processing: Arc<StreamProcessingService>,
    pub monitoring: Arc<MonitoringService>,
    pub consumer_group_management: Arc<ConsumerGroupManagementService>,
    pub event_sourcing: Arc<EventSourcingService>,
    pub service_communication: Arc<ServiceCommunicationService>,
}

/// All handler instances for the DI container
pub struct Handlers {
    pub schema_registry: Arc<SchemaRegistryHandler>,
    pub topic_management: Arc<TopicManagementHandler>,
    pub message_publishing: Arc<MessagePublishingHandler>,
    pub message_consumption: Arc<MessageConsumptionHandler>,
    pub stream_processing: Arc<StreamProcessingHandler>,
    pub monitoring: Arc<MonitoringHandler>,
    pub consumer_group_management: Arc<ConsumerGroupManagementHandler>,
    pub event_sourcing: Arc<EventSourcingHandler>,
    pub service_communication: Arc<ServiceCommunicationHandler>,
}

/// Infrastructure dependencies for service initialization
pub struct ServiceDependencies {
    pub kafka_producer: Arc<KafkaProducer>,
    pub database: Arc<ScyllaDBPool>,
    pub metrics: Arc<MetricsRegistry>,
    pub kafka_brokers: String,
}

/// Dependency Injection Container
pub struct Container {
    // Handlers - Used for gRPC server registration and application setup
    schema_registry_handler: Arc<SchemaRegistryHandler>,
    topic_management_handler: Arc<TopicManagementHandler>,
    message_publishing_handler: Arc<MessagePublishingHandler>,
    message_consumption_handler: Arc<MessageConsumptionHandler>,
    stream_processing_handler: Arc<StreamProcessingHandler>,
    monitoring_handler: Arc<MonitoringHandler>,
    consumer_group_management_handler: Arc<ConsumerGroupManagementHandler>,
    event_sourcing_handler: Arc<EventSourcingHandler>,
    service_communication_handler: Arc<ServiceCommunicationHandler>,

    // Metrics - Used for observability in build_application()
    metrics: Arc<MetricsRegistry>,
}

impl Container {
    // =========================================================================
    // PUBLIC INTERFACE
    // =========================================================================

    /// Create new container with all dependencies
    ///
    /// Initializes infrastructure and builds all layers:
    /// - Infrastructure: ScyllaDB, Redis, Kafka, Schema Registry, Metrics
    /// - Repositories: Data access layer
    /// - Services: Business logic layer
    /// - Handlers: API layer (gRPC)
    ///
    /// # Errors
    /// Returns error if any infrastructure initialization fails
    pub async fn new() -> Result<Self> {
        info!("Initializing dependency container...");

        // Load configuration
        let config =
            load_config().map_err(|e| Error::Internal(format!("Failed to load config: {}", e)))?;

        // Initialize infrastructure (grouped by type for clarity)
        let database = Self::init_database().await?;
        let _cache = Self::init_cache(&config).await?;
        let (kafka_producer, kafka_admin, kafka_brokers) = Self::init_kafka().await?;
        let schema_registry = Arc::new(KafkaSchemaRegistry::new(&Self::get_schema_registry_url()));
        let metrics =
            Arc::new(MetricsRegistry::new().map_err(|e| {
                Error::Internal(format!("Failed to create metrics registry: {}", e))
            })?);

        // Initialize OpaqueTokenManager (for opaque token auth in interceptor)
        let token_secret = std::env::var("TOKEN_SECRET")
            .or_else(|_| std::env::var("OPAQUE_TOKEN_SECRET"))
            .unwrap_or_else(|_| "default-token-secret-at-least-32-chars-long".to_string());

        // Build Redis URL from environment
        let redis_url = if let (Ok(host), Ok(port)) =
            (std::env::var("REDIS_HOST"), std::env::var("REDIS_PORT"))
        {
            let password = std::env::var("REDIS_PASSWORD").ok();
            if let Some(pass) = password {
                format!("redis://:{}@{}:{}", pass, host, port)
            } else {
                format!("redis://{}:{}", host, port)
            }
        } else {
            "redis://localhost:6379".to_string()
        };

        let _token_manager = Arc::new(OpaqueTokenManager::new(
            &token_secret,
            Arc::new(
                RedisPool::from_url(&redis_url)
                    .await
                    .map_err(|e| Error::Internal(format!("Failed to create Redis pool: {}", e)))?,
            ),
        ));

        // Register health checks
        Self::register_health_checks(&kafka_brokers).await;

        // Initialize repositories
        let repos = Self::init_repositories(
            &database,
            &schema_registry,
            &kafka_producer,
            &kafka_admin,
            &kafka_brokers,
        );

        // Initialize DLQ tables
        Self::init_dlq_tables(&database).await;

        // Initialize KRaft metadata tables
        Self::init_kraft_metadata_tables(&database, &kafka_brokers).await;

        // Initialize business services
        let deps = ServiceDependencies {
            kafka_producer: kafka_producer.clone(),
            database: database.clone(),
            metrics: metrics.clone(),
            kafka_brokers: kafka_brokers.clone(),
        };
        let services = Self::init_services(&repos, &deps);

        // Initialize handlers
        let handlers = Self::init_handlers(&services, &kafka_brokers);

        info!("✓ Container initialized with all 9 services");

        Ok(Self {
            schema_registry_handler: handlers.schema_registry,
            topic_management_handler: handlers.topic_management,
            message_publishing_handler: handlers.message_publishing,
            message_consumption_handler: handlers.message_consumption,
            stream_processing_handler: handlers.stream_processing,
            monitoring_handler: handlers.monitoring,
            consumer_group_management_handler: handlers.consumer_group_management,
            event_sourcing_handler: handlers.event_sourcing,
            service_communication_handler: handlers.service_communication,
            metrics,
        })
    }

    /// Build application with all handlers and middleware
    ///
    /// Creates ApplicationConfig with:
    /// - gRPC address binding
    /// - All 9 handlers (cloned from container)
    /// - Rate limiter middleware
    /// - Metrics registry
    ///
    /// # Returns
    /// Application instance ready to start
    pub async fn build_application(&self) -> Result<Arc<Application>> {
        info!("Building application...");

        let grpc_addr = Self::get_grpc_address()?;
        let rate_limiter = Arc::new(RateLimiterMiddleware::new(Self::get_rate_limit_per_sec()));

        let app_config = ApplicationConfig {
            grpc_addr,
            schema_registry_handler: self.schema_registry_handler.clone(),
            topic_management_handler: self.topic_management_handler.clone(),
            message_publishing_handler: self.message_publishing_handler.clone(),
            message_consumption_handler: self.message_consumption_handler.clone(),
            stream_processing_handler: self.stream_processing_handler.clone(),
            monitoring_handler: self.monitoring_handler.clone(),
            consumer_group_management_handler: self.consumer_group_management_handler.clone(),
            event_sourcing_handler: self.event_sourcing_handler.clone(),
            service_communication_handler: self.service_communication_handler.clone(),
            rate_limiter,
            metrics: self.metrics.clone(),
        };

        info!("✓ Application built successfully");
        Ok(Arc::new(Application::new(app_config)))
    }

    /// Get all handlers for gRPC server registration
    pub fn get_handlers(&self) -> Handlers {
        Handlers {
            schema_registry: self.schema_registry_handler.clone(),
            topic_management: self.topic_management_handler.clone(),
            message_publishing: self.message_publishing_handler.clone(),
            message_consumption: self.message_consumption_handler.clone(),
            stream_processing: self.stream_processing_handler.clone(),
            monitoring: self.monitoring_handler.clone(),
            consumer_group_management: self.consumer_group_management_handler.clone(),
            event_sourcing: self.event_sourcing_handler.clone(),
            service_communication: self.service_communication_handler.clone(),
        }
    }

    // =========================================================================
    // INFRASTRUCTURE INITIALIZATION (Private Helpers)
    // =========================================================================

    /// Initialize ScyllaDB connection pool
    async fn init_database() -> Result<Arc<ScyllaDBPool>> {
        info!("Initializing ScyllaDB...");
        let scylla_hosts: Vec<String> = std::env::var("SCYLLADB_HOSTS")
            .unwrap_or_else(|_| "scylladb:9042".to_string())
            .split(',')
            .map(|s| s.trim().to_string())
            .collect();

        let scylla_keyspace =
            std::env::var("SCYLLADB_KEYSPACE").unwrap_or_else(|_| "kafka_db".to_string());

        let scylla_hosts_str: Vec<&str> = scylla_hosts.iter().map(|s| s.as_str()).collect();

        let database = Arc::new(
            ScyllaDBPool::with_keyspace(&scylla_hosts_str, &scylla_keyspace)
                .await
                .map_err(|e| Error::Internal(format!("Failed to create ScyllaDB pool: {}", e)))?,
        );
        info!("✓ ScyllaDB connected");
        Ok(database)
    }

    /// Initialize Redis multi-tier cache
    async fn init_cache(
        config: &crate::infrastructure::Config,
    ) -> Result<Arc<EnhancedMultiTierCache>> {
        info!("Initializing Redis cache...");
        let redis_url = if let Some(password) = &config.redis.password {
            format!(
                "redis://:{}@{}:{}",
                password, config.redis.host, config.redis.port
            )
        } else {
            format!("redis://{}:{}", config.redis.host, config.redis.port)
        };
        let cache_config = EnhancedMultiTierConfig::default();
        let cache = Arc::new(EnhancedMultiTierCache::new(&redis_url, cache_config)?);
        info!("✓ Redis cache initialized");
        Ok(cache)
    }

    /// Initialize Kafka producer, admin, and brokers
    async fn init_kafka() -> Result<(Arc<KafkaProducer>, Arc<KafkaAdmin>, String)> {
        info!("Initializing Kafka...");
        let kafka_brokers =
            std::env::var("KAFKA_BROKERS").unwrap_or_else(|_| "localhost:9092".to_string());
        let kafka_producer = get_producer(&kafka_brokers)
            .await
            .map_err(|e| Error::Internal(format!("Failed to create Kafka producer: {}", e)))?;

        let kafka_admin = Arc::new(
            KafkaAdmin::new(&kafka_brokers)
                .map_err(|e| Error::Internal(format!("Failed to create Kafka admin: {}", e)))?,
        );
        info!("✓ Kafka initialized");
        Ok((kafka_producer, kafka_admin, kafka_brokers))
    }

    /// Get Schema Registry URL from environment
    fn get_schema_registry_url() -> String {
        std::env::var("SCHEMA_REGISTRY_URL").unwrap_or_else(|_| "http://localhost:8081".to_string())
    }

    /// Register health checks for monitoring
    async fn register_health_checks(kafka_brokers: &str) {
        info!("Registering health checks...");
        let health_registry = Arc::new(crate::infrastructure::health::HealthRegistry::new());

        // Kafka health check
        let kafka_brokers_vec: Vec<String> = kafka_brokers
            .split(',')
            .map(|s| s.trim().to_string())
            .collect();
        let kafka_checker = crate::infrastructure::health::KafkaConnectionChecker::new(
            "kafka_connection",
            kafka_brokers_vec,
        );
        health_registry
            .register("kafka", Arc::new(kafka_checker))
            .await;

        // ScyllaDB health check
        let db_checker =
            crate::infrastructure::health::DatabaseHealthChecker::new("scylladb", || Ok(()));
        health_registry
            .register("scylladb", Arc::new(db_checker))
            .await;

        // Redis health check
        let redis_checker = crate::infrastructure::health::SimpleHealthChecker::new("redis");
        health_registry
            .register("redis", Arc::new(redis_checker))
            .await;

        info!("✓ Health checks registered");
    }

    // =========================================================================
    // LAYER INITIALIZATION (Porto Pattern)
    // =========================================================================

    /// Initialize all repositories
    fn init_repositories(
        database: &Arc<ScyllaDBPool>,
        schema_registry: &Arc<KafkaSchemaRegistry>,
        kafka_producer: &Arc<KafkaProducer>,
        kafka_admin: &Arc<KafkaAdmin>,
        kafka_brokers: &str,
    ) -> Repositories {
        info!("Initializing repositories...");
        Repositories {
            schema_registry: Arc::new(SchemaRegistryRepository::new(
                database.clone(),
                schema_registry.clone(),
            )),
            topic_management: Arc::new(TopicManagementRepository::new(
                database.clone(),
                kafka_admin.clone(),
            )),
            message_publishing: Arc::new(MessagePublishingRepository::new(kafka_producer.clone())),
            message_consumption: Arc::new(MessageConsumptionRepository::new(
                kafka_brokers.to_string(),
            )),
            stream_processing: Arc::new(StreamProcessingRepository::new(database.clone())),
            monitoring: Arc::new(MonitoringRepository::new(
                kafka_admin.clone(),
                kafka_brokers.to_string(),
                database.clone(),
            )),
            consumer_group_management: Arc::new(ConsumerGroupManagementRepository::new(
                database.clone(),
                kafka_admin.clone(),
                kafka_brokers.to_string(),
            )),
            event_sourcing: Arc::new(EventSourcingRepository::new(
                database.clone(),
                kafka_producer.clone(),
            )),
            service_communication: Arc::new(ServiceCommunicationRepository::new(database.clone())),
        }
    }

    /// Initialize DLQ tables
    async fn init_dlq_tables(database: &Arc<ScyllaDBPool>) {
        let dlq_repo = Arc::new(DLQMessageRepository::new(database.clone()));
        match dlq_repo.init_tables().await {
            Ok(_) => info!("✓ DLQ tables initialized"),
            Err(e) => warn!("DLQ table initialization failed (may already exist): {}", e),
        }
    }

    /// Initialize KRaft metadata tables and attempt recovery
    async fn init_kraft_metadata_tables(database: &Arc<ScyllaDBPool>, kafka_brokers: &str) {
        use crate::infrastructure::kraft::MetadataManager;

        let metadata_manager = MetadataManager::with_database(kafka_brokers, database.clone());

        // Initialize tables
        match metadata_manager.init_tables().await {
            Ok(_) => info!("✓ KRaft metadata tables initialized"),
            Err(e) => warn!(
                "KRaft table initialization failed (may already exist): {}",
                e
            ),
        }

        // Attempt to recover metadata from persistence
        match metadata_manager.recover_metadata().await {
            Ok(Some(metadata)) => {
                info!("✓ KRaft cluster metadata recovered: {:?}", metadata);
            }
            Ok(None) => {
                info!("No KRaft metadata found in persistence (first startup)");
                // Fetch and persist current metadata
                match metadata_manager.fetch().await {
                    Ok(metadata) => {
                        if let Err(e) = metadata_manager.update(&metadata).await {
                            warn!("Failed to persist initial KRaft metadata: {}", e);
                        }
                    }
                    Err(e) => warn!("Failed to fetch initial KRaft metadata: {}", e),
                }
            }
            Err(e) => warn!("KRaft metadata recovery failed: {}", e),
        }
    }

    /// Initialize all business services
    fn init_services(repos: &Repositories, deps: &ServiceDependencies) -> Services {
        info!("Initializing services...");
        Services {
            schema_registry: Arc::new(SchemaRegistryService::new(
                repos.schema_registry.clone(),
                deps.metrics.clone(),
            )),
            topic_management: Arc::new(TopicManagementService::new(
                repos.topic_management.clone(),
                deps.metrics.clone(),
            )),
            message_publishing: Arc::new(MessagePublishingService::new(
                repos.message_publishing.clone(),
                deps.metrics.clone(),
            )),
            message_consumption: Arc::new(MessageConsumptionService::new(
                repos.message_consumption.clone(),
                deps.metrics.clone(),
                deps.kafka_producer.clone(),
                deps.database.clone(),
            )),
            stream_processing: Arc::new(StreamProcessingService::new(
                repos.stream_processing.clone(),
                deps.metrics.clone(),
            )),
            monitoring: Arc::new(MonitoringService::new(
                repos.monitoring.clone(),
                deps.metrics.clone(),
            )),
            consumer_group_management: Arc::new(ConsumerGroupManagementService::new(
                repos.consumer_group_management.clone(),
                repos.monitoring.clone(),
                deps.metrics.clone(),
            )),
            event_sourcing: Arc::new(EventSourcingService::new(
                repos.event_sourcing.clone(),
                deps.metrics.clone(),
            )),
            service_communication: Arc::new(ServiceCommunicationService::new(
                repos.service_communication.clone(),
                deps.kafka_producer.clone(),
                deps.metrics.clone(),
                "service-22-kafka".to_string(),
                deps.kafka_brokers.clone(),
            )),
        }
    }

    /// Initialize all gRPC handlers
    fn init_handlers(services: &Services, kafka_brokers: &str) -> Handlers {
        info!("Initializing handlers...");
        Handlers {
            schema_registry: Arc::new(SchemaRegistryHandler::new(services.schema_registry.clone())),
            topic_management: Arc::new(TopicManagementHandler::new(
                services.topic_management.clone(),
            )),
            message_publishing: Arc::new(MessagePublishingHandler::new(
                services.message_publishing.clone(),
            )),
            message_consumption: Arc::new(MessageConsumptionHandler::new(
                services.message_consumption.clone(),
            )),
            stream_processing: Arc::new(StreamProcessingHandler::new(
                services.stream_processing.clone(),
            )),
            monitoring: Arc::new(MonitoringHandler::new(services.monitoring.clone())),
            consumer_group_management: Arc::new(ConsumerGroupManagementHandler::new(
                services.consumer_group_management.clone(),
            )),
            event_sourcing: Arc::new(EventSourcingHandler::new(
                services.event_sourcing.clone(),
                kafka_brokers.to_string(),
            )),
            service_communication: Arc::new(ServiceCommunicationHandler::new(
                services.service_communication.clone(),
            )),
        }
    }

    // =========================================================================
    // CONFIGURATION HELPERS
    // =========================================================================

    /// Get gRPC server address from environment
    fn get_grpc_address() -> Result<SocketAddr> {
        const DEFAULT_PORT: u16 = 8022;
        let grpc_port = std::env::var("GRPC_PORT")
            .unwrap_or_else(|_| DEFAULT_PORT.to_string())
            .parse::<u16>()
            .unwrap_or(DEFAULT_PORT);

        format!("0.0.0.0:{}", grpc_port)
            .parse()
            .map_err(|e| Error::Internal(format!("Invalid gRPC address: {}", e)))
    }

    /// Get rate limit per second from environment
    fn get_rate_limit_per_sec() -> u32 {
        const DEFAULT_RATE_LIMIT: u32 = 10_000;
        std::env::var("RATE_LIMIT_PER_SEC")
            .unwrap_or_else(|_| DEFAULT_RATE_LIMIT.to_string())
            .parse::<u32>()
            .unwrap_or(DEFAULT_RATE_LIMIT)
    }
}
