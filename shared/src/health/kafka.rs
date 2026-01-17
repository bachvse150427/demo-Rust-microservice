//! Kafka health checkers
//!
//! Health checks cho Kafka connection, topics, producers, và consumers.

use crate::health::{HealthCheckResult, HealthChecker};
use crate::kafka::admin::KafkaAdmin;
use crate::kafka::consumer::KafkaConsumer;
use crate::kafka::producer::KafkaProducer;
use async_trait::async_trait;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::Consumer;
use std::time::Duration;
use tokio::time::timeout;
use tracing::{debug, warn};

/// Kafka connection health checker
pub struct KafkaConnectionChecker {
    name: String,
    brokers: Vec<String>,
    check_timeout: Duration,
}

impl KafkaConnectionChecker {
    /// Create a new Kafka connection health checker
    pub fn new(name: impl Into<String>, brokers: Vec<String>) -> Self {
        Self {
            name: name.into(),
            brokers,
            check_timeout: Duration::from_secs(5),
        }
    }

    /// Set check timeout
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.check_timeout = timeout;
        self
    }
}

#[async_trait]
impl HealthChecker for KafkaConnectionChecker {
    async fn check(&self) -> HealthCheckResult {
        if self.brokers.is_empty() {
            return HealthCheckResult::unhealthy("No Kafka brokers configured".to_string());
        }

        debug!(
            name = %self.name,
            brokers = ?self.brokers,
            "Checking Kafka connection"
        );

        // Try to create consumer and get metadata to test connection
        let brokers_str = self.brokers.join(",");
        match timeout(self.check_timeout, async {
            // Create a temporary consumer to test connection and fetch metadata
            let consumer: rdkafka::consumer::StreamConsumer = ClientConfig::new()
                .set("bootstrap.servers", &brokers_str)
                .set("group.id", "health-check-connection")
                .set("session.timeout.ms", "3000")
                .create()
                .map_err(|e| format!("Failed to create consumer: {}", e))?;

            // Get metadata to verify connection
            let metadata = consumer
                .fetch_metadata(None, Duration::from_secs(3))
                .map_err(|e| format!("Failed to fetch metadata: {}", e))?;

            // Check if we got any brokers
            if metadata.brokers().is_empty() {
                return Err("No brokers found in metadata".to_string());
            }

            Ok::<(), String>(())
        })
        .await
        {
            Ok(Ok(_)) => {
                debug!(name = %self.name, "Kafka connection check passed");
                HealthCheckResult::healthy(format!(
                    "Kafka connection to {:?} is healthy",
                    self.brokers
                ))
            }
            Ok(Err(e)) => {
                warn!(name = %self.name, error = %e, "Kafka connection check failed");
                HealthCheckResult::unhealthy(format!("Kafka connection failed: {}", e))
            }
            Err(_) => {
                warn!(name = %self.name, "Kafka connection check timeout");
                HealthCheckResult::unhealthy(format!(
                    "Kafka connection timeout after {:?}",
                    self.check_timeout
                ))
            }
        }
    }

    fn name(&self) -> &str {
        &self.name
    }
}

/// Kafka topic health checker
pub struct KafkaTopicChecker {
    name: String,
    admin: Option<KafkaAdmin>,
    topic: String,
    check_timeout: Duration,
}

impl KafkaTopicChecker {
    /// Create a new Kafka topic health checker
    pub fn new(name: impl Into<String>, topic: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            admin: None,
            topic: topic.into(),
            check_timeout: Duration::from_secs(5),
        }
    }

    /// Set admin client
    pub fn with_admin(mut self, admin: KafkaAdmin) -> Self {
        self.admin = Some(admin);
        self
    }

    /// Set check timeout
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.check_timeout = timeout;
        self
    }
}

#[async_trait]
impl HealthChecker for KafkaTopicChecker {
    async fn check(&self) -> HealthCheckResult {
        if self.topic.is_empty() {
            return HealthCheckResult::unhealthy("Topic name is empty".to_string());
        }

        debug!(
            name = %self.name,
            topic = %self.topic,
            "Checking Kafka topic"
        );

        if let Some(admin) = &self.admin {
            match timeout(self.check_timeout, async {
                // Use admin.topic_exists() to check if topic exists
                admin
                    .topic_exists(&self.topic)
                    .map_err(|e| format!("Failed to check topic: {}", e))
            })
            .await
            {
                Ok(Ok(true)) => {
                    debug!(name = %self.name, topic = %self.topic, "Kafka topic check passed");
                    HealthCheckResult::healthy(format!(
                        "Topic '{}' exists and is healthy",
                        self.topic
                    ))
                }
                Ok(Ok(false)) => {
                    warn!(name = %self.name, topic = %self.topic, "Kafka topic does not exist");
                    HealthCheckResult::unhealthy(format!("Topic '{}' does not exist", self.topic))
                }
                Ok(Err(e)) => {
                    warn!(name = %self.name, topic = %self.topic, error = %e, "Kafka topic check failed");
                    HealthCheckResult::unhealthy(format!(
                        "Topic '{}' check failed: {}",
                        self.topic, e
                    ))
                }
                Err(_) => {
                    warn!(name = %self.name, topic = %self.topic, "Kafka topic check timeout");
                    HealthCheckResult::unhealthy(format!(
                        "Topic '{}' check timeout after {:?}",
                        self.topic, self.check_timeout
                    ))
                }
            }
        } else {
            warn!(name = %self.name, "Kafka admin client not configured");
            HealthCheckResult::unhealthy("Kafka admin client not configured".to_string())
        }
    }

    fn name(&self) -> &str {
        &self.name
    }
}

/// Kafka producer health checker
pub struct KafkaProducerChecker {
    name: String,
    producer: Option<KafkaProducer>,
    test_topic: String,
    check_timeout: Duration,
}

impl KafkaProducerChecker {
    /// Create a new Kafka producer health checker
    pub fn new(name: impl Into<String>, test_topic: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            producer: None,
            test_topic: test_topic.into(),
            check_timeout: Duration::from_secs(5),
        }
    }

    /// Set producer
    pub fn with_producer(mut self, producer: KafkaProducer) -> Self {
        self.producer = Some(producer);
        self
    }

    /// Set check timeout
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.check_timeout = timeout;
        self
    }
}

#[async_trait]
impl HealthChecker for KafkaProducerChecker {
    async fn check(&self) -> HealthCheckResult {
        if self.test_topic.is_empty() {
            return HealthCheckResult::unhealthy("Test topic is empty".to_string());
        }

        debug!(
            name = %self.name,
            test_topic = %self.test_topic,
            "Checking Kafka producer"
        );

        if let Some(producer) = &self.producer {
            match timeout(self.check_timeout, async {
                // Send a test message to verify producer functionality
                let test_key = format!(
                    "health-check-{}",
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or(Duration::from_secs(0))
                        .as_secs()
                );
                let test_value = b"health-check-message";

                // Use producer.publish() to send test message
                producer
                    .publish(&self.test_topic, Some(&test_key), test_value)
                    .await
                    .map_err(|e| format!("Failed to send test message: {}", e))?;

                Ok::<(), String>(())
            })
            .await
            {
                Ok(Ok(_)) => {
                    debug!(name = %self.name, "Kafka producer check passed");
                    HealthCheckResult::healthy("Kafka producer is healthy".to_string())
                }
                Ok(Err(e)) => {
                    warn!(name = %self.name, error = %e, "Kafka producer check failed");
                    HealthCheckResult::unhealthy(format!("Kafka producer failed: {}", e))
                }
                Err(_) => {
                    warn!(name = %self.name, "Kafka producer check timeout");
                    HealthCheckResult::unhealthy(format!(
                        "Kafka producer timeout after {:?}",
                        self.check_timeout
                    ))
                }
            }
        } else {
            warn!(name = %self.name, "Kafka producer not configured");
            HealthCheckResult::unhealthy("Kafka producer not configured".to_string())
        }
    }

    fn name(&self) -> &str {
        &self.name
    }
}

/// Kafka consumer health checker
pub struct KafkaConsumerChecker {
    name: String,
    consumer: Option<KafkaConsumer>,
    test_topic: String,
    group_id: String,
    check_timeout: Duration,
}

impl KafkaConsumerChecker {
    /// Create a new Kafka consumer health checker
    pub fn new(
        name: impl Into<String>,
        test_topic: impl Into<String>,
        group_id: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            consumer: None,
            test_topic: test_topic.into(),
            group_id: group_id.into(),
            check_timeout: Duration::from_secs(5),
        }
    }

    /// Set consumer
    pub fn with_consumer(mut self, consumer: KafkaConsumer) -> Self {
        self.consumer = Some(consumer);
        self
    }

    /// Set check timeout
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.check_timeout = timeout;
        self
    }
}

#[async_trait]
impl HealthChecker for KafkaConsumerChecker {
    async fn check(&self) -> HealthCheckResult {
        if self.test_topic.is_empty() {
            return HealthCheckResult::unhealthy("Test topic is empty".to_string());
        }

        if self.group_id.is_empty() {
            return HealthCheckResult::unhealthy("Group ID is empty".to_string());
        }

        debug!(
            name = %self.name,
            test_topic = %self.test_topic,
            group_id = %self.group_id,
            "Checking Kafka consumer"
        );

        if let Some(consumer) = &self.consumer {
            match timeout(self.check_timeout, async {
                // Try to subscribe to topic to verify consumer functionality
                consumer
                    .subscribe(&[&self.test_topic])
                    .map_err(|e| format!("Failed to subscribe to topic: {}", e))?;

                Ok::<(), String>(())
            })
            .await
            {
                Ok(Ok(_)) => {
                    debug!(name = %self.name, "Kafka consumer check passed");
                    HealthCheckResult::healthy("Kafka consumer is healthy".to_string())
                }
                Ok(Err(e)) => {
                    warn!(name = %self.name, error = %e, "Kafka consumer check failed");
                    HealthCheckResult::unhealthy(format!("Kafka consumer failed: {}", e))
                }
                Err(_) => {
                    warn!(name = %self.name, "Kafka consumer check timeout");
                    HealthCheckResult::unhealthy(format!(
                        "Kafka consumer timeout after {:?}",
                        self.check_timeout
                    ))
                }
            }
        } else {
            warn!(name = %self.name, "Kafka consumer not configured");
            HealthCheckResult::unhealthy("Kafka consumer not configured".to_string())
        }
    }

    fn name(&self) -> &str {
        &self.name
    }
}
