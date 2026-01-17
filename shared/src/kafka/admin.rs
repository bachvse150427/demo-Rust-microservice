//! Kafka admin client
//!
//! Topic creation, deletion, and management.

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::Consumer;
use rdkafka::consumer::StreamConsumer;
use std::time::Duration;
use thiserror::Error;

#[cfg(feature = "kafka-cli-fallback")]
use crate::kafka::cli::{KafkaCli, KafkaCliConfig, KafkaCliError};

/// Kafka admin errors
#[derive(Debug, Error)]
pub enum KafkaAdminError {
    #[error("Kafka error: {0}")]
    KafkaError(String),
    #[error("Topic creation error: {0}")]
    TopicCreationError(String),
}

/// Kafka admin client
pub struct KafkaAdmin {
    admin: AdminClient<rdkafka::client::DefaultClientContext>,
    brokers: String,
    #[cfg(feature = "kafka-cli-fallback")]
    cli_fallback: Option<KafkaCli>,
}

impl KafkaAdmin {
    /// Create new Kafka admin client
    pub fn new(brokers: &str) -> Result<Self, KafkaAdminError> {
        Self::new_with_cli_fallback(brokers, None)
    }

    /// Create new Kafka admin client with CLI fallback
    #[cfg(feature = "kafka-cli-fallback")]
    pub fn new_with_cli_fallback(
        brokers: &str,
        docker_container: Option<String>,
    ) -> Result<Self, KafkaAdminError> {
        let admin: AdminClient<rdkafka::client::DefaultClientContext> = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("socket.timeout.ms", "30000") // 30 seconds socket timeout
            .set("request.timeout.ms", "30000") // 30 seconds request timeout
            .set("api.version.fallback.ms", "0") // Don't use fallback version
            .set("broker.version.fallback", "0.10.0.0") // Fallback broker version
            .set("enable.idempotence", "false") // Not needed for admin operations
            .create()
            .map_err(|e| KafkaAdminError::KafkaError(e.to_string()))?;

        // Create CLI fallback with appropriate execution mode
        // If docker_container is provided, use Docker mode
        // Otherwise, try direct execution (kafka-topics.sh from PATH)
        let cli_fallback = if let Some(container) = docker_container {
            // Docker execution mode: docker exec <container> kafka-topics.sh ...
            Some(KafkaCli::new(KafkaCliConfig {
                brokers: brokers.to_string(),
                docker_container: Some(container),
                ..Default::default()
            }))
        } else {
            // Direct execution mode: kafka-topics.sh ... (from PATH)
            // Requires Kafka CLI tools to be installed locally
            Some(KafkaCli::new(KafkaCliConfig {
                brokers: brokers.to_string(),
                docker_container: None, // Direct execution
                ..Default::default()
            }))
        };

        Ok(KafkaAdmin {
            admin,
            brokers: brokers.to_string(),
            cli_fallback,
        })
    }

    /// Create new Kafka admin client (without CLI fallback)
    #[cfg(not(feature = "kafka-cli-fallback"))]
    pub fn new_with_cli_fallback(
        brokers: &str,
        _docker_container: Option<String>,
    ) -> Result<Self, KafkaAdminError> {
        let admin: AdminClient<rdkafka::client::DefaultClientContext> = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("socket.timeout.ms", "30000")
            .set("request.timeout.ms", "30000")
            .set("api.version.fallback.ms", "0")
            .set("broker.version.fallback", "0.10.0.0")
            .set("enable.idempotence", "false")
            .create()
            .map_err(|e| KafkaAdminError::KafkaError(e.to_string()))?;
        Ok(KafkaAdmin {
            admin,
            brokers: brokers.to_string(),
        })
    }

    /// Warm up AdminClient by fetching cluster metadata
    /// This helps ensure the client is ready before operations
    async fn warm_up(&self) -> Result<(), KafkaAdminError> {
        // Create a temporary consumer to fetch metadata and warm up the connection
        let brokers = self.get_brokers()?;
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", "admin-warmup-temp")
            .set("session.timeout.ms", "5000")
            .create()
            .map_err(|e| KafkaAdminError::KafkaError(e.to_string()))?;

        // Fetch metadata to warm up the connection
        let _ = consumer
            .fetch_metadata(None, Duration::from_secs(5))
            .map_err(|e| KafkaAdminError::KafkaError(format!("Warm up failed: {}", e)))?;

        Ok(())
    }

    /// Create topic with retry logic and CLI fallback
    pub async fn create_topic(
        &self,
        topic_name: &str,
        partitions: i32,
        replication: i32,
    ) -> Result<(), KafkaAdminError> {
        use tracing::{debug, warn};

        debug!(
            topic = topic_name,
            partitions = partitions,
            replication = replication,
            "Starting topic creation"
        );

        // Warm up the connection first
        let _ = self.warm_up().await; // Ignore warm up errors, just try to connect

        // Retry logic with exponential backoff
        // Production: 3 retries for resilience
        // Tests: 1 retry for faster execution
        let max_retries = if cfg!(test) { 1 } else { 3 };
        let mut delay = Duration::from_millis(500);
        let mut rdkafka_succeeded = false;
        let mut last_rdkafka_error: Option<String> = None;

        for attempt in 0..=max_retries {
            debug!(
                topic = topic_name,
                attempt = attempt,
                max_retries = max_retries,
                "Attempting rdkafka create_topic"
            );

            let topic = NewTopic::new(topic_name, partitions, TopicReplication::Fixed(replication));
            // Production timeout: 30s for reliability
            // Test timeout: 10s for faster execution
            let timeout_secs = if cfg!(test) { 10 } else { 30 };
            let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(timeout_secs)));

            // create_topics returns Result<Vec<Result<String, (String, RDKafkaErrorCode)>>, RDKafkaError>
            match self.admin.create_topics(&[topic], &opts).await {
                Ok(results) => {
                    // Check for errors in results
                    let mut has_error = false;
                    for result in results {
                        if let Err((name, code)) = result {
                            // Check if error is "TopicAlreadyExists" - that's OK (idempotent)
                            if format!("{:?}", code).contains("TopicAlreadyExists") {
                                debug!(
                                    topic = topic_name,
                                    "Topic already exists (idempotent success)"
                                );
                                return Ok(());
                            }
                            // If it's a timeout or connection error, retry
                            let error_str = format!("{:?}", code);
                            last_rdkafka_error = Some(format!("Topic {}: {:?}", name, code));

                            if attempt < max_retries
                                && (error_str.contains("TimedOut")
                                    || error_str.contains("Local: Timed out")
                                    || error_str.contains("OperationTimedOut")
                                    || error_str.contains("Network")
                                    || error_str.contains("Connection"))
                            {
                                warn!(
                                    topic = topic_name,
                                    attempt = attempt,
                                    error = %last_rdkafka_error.as_ref().unwrap(),
                                    "rdkafka timeout/connection error, will retry"
                                );
                                has_error = true;
                                break;
                            }
                            // Non-retryable error - break to try CLI fallback
                            warn!(
                                topic = topic_name,
                                error = %last_rdkafka_error.as_ref().unwrap(),
                                "rdkafka non-retryable error, will try CLI fallback"
                            );
                            has_error = true;
                            break;
                        }
                    }
                    // If no errors, success
                    if !has_error {
                        debug!(topic = topic_name, "rdkafka create_topic succeeded");
                        rdkafka_succeeded = true;
                        break;
                    }
                }
                Err(e) => {
                    let error_str = e.to_string();
                    last_rdkafka_error = Some(error_str.clone());

                    debug!(
                        topic = topic_name,
                        attempt = attempt,
                        error = %error_str,
                        "rdkafka create_topics returned error"
                    );

                    // Retry on timeout or connection errors
                    if attempt < max_retries
                        && (error_str.contains("TimedOut")
                            || error_str.contains("Timed out")
                            || error_str.contains("OperationTimedOut")
                            || error_str.contains("Network")
                            || error_str.contains("Connection"))
                    {
                        warn!(
                            topic = topic_name,
                            attempt = attempt,
                            delay_ms = delay.as_millis(),
                            "rdkafka timeout/connection error, retrying with backoff"
                        );
                        // Exponential backoff with jitter
                        tokio::time::sleep(delay).await;
                        delay = Duration::from_millis(delay.as_millis() as u64 * 2)
                            .min(Duration::from_secs(5));
                        continue;
                    }
                    // If not retryable, break to try CLI fallback
                    warn!(
                        topic = topic_name,
                        error = %error_str,
                        "rdkafka non-retryable error, will try CLI fallback"
                    );
                    break;
                }
            }
        }

        // If rdkafka succeeded, return success
        if rdkafka_succeeded {
            return Ok(());
        }

        // Log that we're moving to CLI fallback
        warn!(
            topic = topic_name,
            rdkafka_error = %last_rdkafka_error.as_ref().unwrap_or(&"Unknown".to_string()),
            "All rdkafka retries exhausted, attempting CLI fallback"
        );

        // If all retries failed, try CLI fallback if available
        #[cfg(feature = "kafka-cli-fallback")]
        if let Some(cli) = &self.cli_fallback {
            use tracing::warn;
            warn!(
                topic = topic_name,
                "All rdkafka retries failed, attempting CLI fallback"
            );
            match cli.create_topic(topic_name, partitions, replication).await {
                Ok(()) => {
                    use tracing::info;
                    info!(
                        topic = topic_name,
                        "Successfully created topic via CLI fallback"
                    );
                    return Ok(());
                }
                Err(KafkaCliError::TopicAlreadyExists(_)) => {
                    // Topic already exists is OK (idempotent)
                    use tracing::debug;
                    debug!(
                        topic = topic_name,
                        "Topic already exists (idempotent success via CLI fallback)"
                    );
                    return Ok(());
                }
                Err(KafkaCliError::ExecutionError(msg)) => {
                    use tracing::error;
                    error!(
                        topic = topic_name,
                        error = %msg,
                        "CLI fallback failed"
                    );
                    return Err(KafkaAdminError::KafkaError(format!(
                        "CLI fallback failed: {}",
                        msg
                    )));
                }
                Err(KafkaCliError::Timeout) => {
                    use tracing::error;
                    error!(topic = topic_name, "CLI fallback timeout");
                    return Err(KafkaAdminError::KafkaError(
                        "CLI fallback timeout".to_string(),
                    ));
                }
                Err(KafkaCliError::InvalidConfig(msg)) => {
                    return Err(KafkaAdminError::TopicCreationError(msg));
                }
                Err(KafkaCliError::TopicNotFound(_)) => {
                    return Err(KafkaAdminError::TopicCreationError(
                        "Topic not found".to_string(),
                    ));
                }
            }
        }

        Err(KafkaAdminError::KafkaError(format!(
            "Failed to create topic {} after {} retries",
            topic_name, max_retries
        )))
    }

    /// Delete topic with CLI fallback
    pub async fn delete_topic(&self, topic_name: &str) -> Result<(), KafkaAdminError> {
        let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(5)));

        // Try rdkafka first
        match self.admin.delete_topics(&[topic_name], &opts).await {
            Ok(results) => {
                // Check for errors in results
                for result in results {
                    if let Err((_name, code)) = result {
                        // Check if error is "TopicNotFound" - that's OK (idempotent)
                        let error_str = format!("{:?}", code);
                        if error_str.contains("TopicNotFound")
                            || error_str.contains("UnknownTopicOrPartitionException")
                        {
                            return Ok(());
                        }
                        // For other errors, try CLI fallback
                        break;
                    }
                }
                // If no errors, success
                return Ok(());
            }
            Err(e) => {
                let error_str = e.to_string();
                // If timeout or connection error, try CLI fallback
                if !(error_str.contains("TimedOut")
                    || error_str.contains("Timed out")
                    || error_str.contains("OperationTimedOut")
                    || error_str.contains("Network")
                    || error_str.contains("Connection"))
                {
                    // Non-retryable error, try CLI fallback anyway
                }
            }
        }

        // If rdkafka failed, try CLI fallback if available
        #[cfg(feature = "kafka-cli-fallback")]
        if let Some(cli) = &self.cli_fallback {
            use tracing::warn;
            warn!(
                topic = topic_name,
                "rdkafka delete failed, attempting CLI fallback"
            );
            match cli.delete_topic(topic_name).await {
                Ok(()) => {
                    use tracing::info;
                    info!(
                        topic = topic_name,
                        "Successfully deleted topic via CLI fallback"
                    );
                    return Ok(());
                }
                Err(KafkaCliError::TopicNotFound(_)) => {
                    // Topic not found is OK (idempotent)
                    use tracing::debug;
                    debug!(
                        topic = topic_name,
                        "Topic not found (idempotent success via CLI fallback)"
                    );
                    return Ok(());
                }
                Err(KafkaCliError::ExecutionError(msg)) => {
                    use tracing::error;
                    error!(
                        topic = topic_name,
                        error = %msg,
                        "CLI fallback delete failed"
                    );
                    return Err(KafkaAdminError::KafkaError(format!(
                        "CLI fallback failed: {}",
                        msg
                    )));
                }
                Err(KafkaCliError::Timeout) => {
                    use tracing::error;
                    error!(topic = topic_name, "CLI fallback delete timeout");
                    return Err(KafkaAdminError::KafkaError(
                        "CLI fallback timeout".to_string(),
                    ));
                }
                Err(KafkaCliError::InvalidConfig(msg)) => {
                    return Err(KafkaAdminError::KafkaError(msg));
                }
                Err(KafkaCliError::TopicAlreadyExists(_)) => {
                    // This shouldn't happen for delete, but handle gracefully
                    return Err(KafkaAdminError::KafkaError(
                        "Unexpected error: TopicAlreadyExists on delete".to_string(),
                    ));
                }
            }
        }

        Err(KafkaAdminError::KafkaError(format!(
            "Failed to delete topic {}",
            topic_name
        )))
    }

    /// List topics (check if topic exists)
    pub fn topic_exists(&self, topic_name: &str) -> Result<bool, KafkaAdminError> {
        // Create a temporary consumer to fetch metadata and check topic existence
        // This is a workaround since AdminClient doesn't directly expose fetch_metadata
        // In production, you might want to cache this or use a dedicated metadata client

        // Get brokers from the admin client config (we'll need to store this)
        // For now, we'll use a simpler approach: try to subscribe to the topic
        // If subscription succeeds, the topic exists

        // Alternative: Create a temporary consumer to check topic
        // This is acceptable for health checks as it's a lightweight operation
        let brokers = self.get_brokers()?;
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", "health-check-temp")
            .set("enable.partition.eof", "false")
            .set("session.timeout.ms", "3000")
            .create()
            .map_err(|e| KafkaAdminError::KafkaError(e.to_string()))?;

        // Try to fetch metadata for the topic
        let metadata = consumer
            .fetch_metadata(Some(topic_name), Duration::from_secs(3))
            .map_err(|e| KafkaAdminError::KafkaError(e.to_string()))?;

        // Check if topic exists in metadata
        Ok(metadata.topics().iter().any(|t| t.name() == topic_name))
    }

    /// Get brokers from admin client (helper method)
    fn get_brokers(&self) -> Result<String, KafkaAdminError> {
        Ok(self.brokers.clone())
    }
}
