//! Kafka CLI wrapper for topic management
//!
//! Production-grade wrapper for kafka-topics.sh CLI tool.
//! Provides fallback mechanism when rdkafka AdminClient times out.
//!
//! Features:
//! - Timeout protection
//! - Retry logic with exponential backoff
//! - **Dual execution modes**:
//!   - **Docker execution**: `docker exec <container> kafka-topics.sh ...` (preferred in containers)
//!   - **Direct execution**: `kafka-topics.sh ...` (when CLI tools are in PATH)
//! - Comprehensive error handling
//! - Idempotent operations
//!
//! ## Execution Modes
//!
//! ### Docker Mode (Recommended for Containerized Environments)
//! ```rust
//! KafkaCliConfig {
//!     docker_container: Some("usc-kafka".to_string()),
//!     ..Default::default()
//! }
//! ```
//! **When to use**: Running in Docker/Kubernetes, Kafka CLI not in PATH
//!
//! ### Direct Mode (For Local Development)
//! ```rust
//! KafkaCliConfig {
//!     docker_container: None, // Uses kafka-topics.sh from PATH
//!     ..Default::default()
//! }
//! ```
//! **When to use**: Kafka installed locally, CLI tools in PATH

use std::process::Command;
use std::time::Duration;
use thiserror::Error;
use tokio::time::sleep;
// Logging is always available (tracing is a required dependency)
use tracing::{debug, error, info, warn};

/// Kafka CLI errors
#[derive(Debug, Error)]
pub enum KafkaCliError {
    #[error("CLI execution error: {0}")]
    ExecutionError(String),
    #[error("Timeout error: operation exceeded timeout")]
    Timeout,
    #[error("Topic already exists: {0}")]
    TopicAlreadyExists(String),
    #[error("Topic not found: {0}")]
    TopicNotFound(String),
    #[error("Invalid configuration: {0}")]
    InvalidConfig(String),
}

/// Kafka CLI wrapper configuration
#[derive(Debug, Clone)]
pub struct KafkaCliConfig {
    /// Kafka brokers (e.g., "localhost:9092")
    pub brokers: String,
    /// Docker container name (if using Docker execution)
    pub docker_container: Option<String>,
    /// Command timeout
    pub timeout: Duration,
    /// Maximum retry attempts
    pub max_retries: usize,
    /// Initial retry delay
    pub initial_retry_delay: Duration,
}

impl Default for KafkaCliConfig {
    fn default() -> Self {
        Self {
            brokers: "localhost:9092".to_string(),
            // Default to None (direct mode) - can be overridden to use Docker
            // For Docker: set docker_container: Some("usc-kafka".to_string())
            docker_container: None,
            timeout: Duration::from_secs(30),
            max_retries: 3,
            initial_retry_delay: Duration::from_millis(500),
        }
    }
}

impl KafkaCliConfig {
    /// Create config with Docker execution mode
    ///
    /// Executes: `docker exec <container> kafka-topics.sh ...`
    ///
    /// Use this when running in Docker/Kubernetes environments.
    pub fn with_docker(container_name: String) -> Self {
        Self {
            docker_container: Some(container_name),
            ..Default::default()
        }
    }

    /// Create config with direct execution mode
    ///
    /// Executes: `kafka-topics.sh ...` (from PATH)
    ///
    /// Use this when Kafka CLI tools are installed locally.
    /// Requires `kafka-topics.sh` to be in PATH.
    pub fn with_direct_execution() -> Self {
        Self {
            docker_container: None,
            ..Default::default()
        }
    }
}

/// Kafka CLI wrapper
pub struct KafkaCli {
    config: KafkaCliConfig,
}

impl KafkaCli {
    /// Create new Kafka CLI wrapper
    pub fn new(config: KafkaCliConfig) -> Self {
        Self { config }
    }

    /// Create topic using Kafka CLI
    pub async fn create_topic(
        &self,
        topic_name: &str,
        partitions: i32,
        replication: i32,
    ) -> Result<(), KafkaCliError> {
        info!(
            topic = topic_name,
            partitions = partitions,
            replication = replication,
            mode = if self.config.docker_container.is_some() {
                "docker"
            } else {
                "direct"
            },
            "Creating Kafka topic via CLI"
        );

        // Validate inputs
        if topic_name.is_empty() {
            return Err(KafkaCliError::InvalidConfig(
                "Topic name cannot be empty".to_string(),
            ));
        }
        if partitions <= 0 {
            return Err(KafkaCliError::InvalidConfig(
                "Partitions must be greater than 0".to_string(),
            ));
        }
        if replication <= 0 {
            return Err(KafkaCliError::InvalidConfig(
                "Replication factor must be greater than 0".to_string(),
            ));
        }

        // Retry logic with exponential backoff
        let mut delay = self.config.initial_retry_delay;
        let mut last_error = None;

        for attempt in 0..=self.config.max_retries {
            if attempt > 0 {
                debug!(
                    topic = topic_name,
                    attempt = attempt,
                    delay_ms = delay.as_millis(),
                    "Retrying Kafka CLI command"
                );
            }

            match self
                .execute_create_topic(topic_name, partitions, replication)
                .await
            {
                Ok(()) => {
                    info!(
                        topic = topic_name,
                        "Successfully created Kafka topic via CLI"
                    );
                    return Ok(());
                }
                Err(KafkaCliError::TopicAlreadyExists(_)) => {
                    // Topic already exists is OK (idempotent)
                    debug!(
                        topic = topic_name,
                        "Topic already exists (idempotent success)"
                    );
                    return Ok(());
                }
                Err(e) => {
                    warn!(
                        topic = topic_name,
                        attempt = attempt,
                        error = %e,
                        "Kafka CLI command failed, will retry"
                    );
                    last_error = Some(e);
                    if attempt < self.config.max_retries {
                        sleep(delay).await;
                        delay = Duration::from_millis(
                            (delay.as_millis() as u64 * 2)
                                .min(self.config.timeout.as_millis() as u64),
                        );
                    }
                }
            }
        }

        error!(
            topic = topic_name,
            max_retries = self.config.max_retries,
            "Failed to create Kafka topic after all retries"
        );

        Err(last_error
            .unwrap_or_else(|| KafkaCliError::ExecutionError("Max retries exceeded".to_string())))
    }

    /// Execute create topic command
    async fn execute_create_topic(
        &self,
        topic_name: &str,
        partitions: i32,
        replication: i32,
    ) -> Result<(), KafkaCliError> {
        let mut cmd = self.build_command();
        cmd.arg("--create")
            .arg("--topic")
            .arg(topic_name)
            .arg("--partitions")
            .arg(partitions.to_string())
            .arg("--replication-factor")
            .arg(replication.to_string());

        self.execute_command(cmd).await
    }

    /// Delete topic using Kafka CLI
    pub async fn delete_topic(&self, topic_name: &str) -> Result<(), KafkaCliError> {
        if topic_name.is_empty() {
            return Err(KafkaCliError::InvalidConfig(
                "Topic name cannot be empty".to_string(),
            ));
        }

        let mut cmd = self.build_command();
        cmd.arg("--delete").arg("--topic").arg(topic_name);

        self.execute_command(cmd).await
    }

    /// Check if topic exists
    pub async fn topic_exists(&self, topic_name: &str) -> Result<bool, KafkaCliError> {
        if topic_name.is_empty() {
            return Err(KafkaCliError::InvalidConfig(
                "Topic name cannot be empty".to_string(),
            ));
        }

        let mut cmd = self.build_command();
        cmd.arg("--list").arg("--topic").arg(topic_name);

        match self.execute_command(cmd).await {
            Ok(()) => Ok(true),
            Err(KafkaCliError::TopicNotFound(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Build command based on execution mode
    ///
    /// Supports two modes:
    /// 1. Docker execution: `docker exec <container> kafka-topics.sh ...` (when docker_container is set)
    /// 2. Direct execution: `kafka-topics.sh ...` (when kafka-topics.sh is in PATH)
    ///
    /// Docker mode is preferred in containerized environments.
    /// Direct mode works when Kafka CLI tools are installed locally.
    ///
    /// **Important**: When using Docker mode, broker address is automatically converted:
    /// - `localhost:29092` (external) → `kafka:9092` (internal)
    /// - This ensures CLI commands inside container can connect to Kafka
    fn build_command(&self) -> Command {
        let mut cmd = if let Some(container) = &self.config.docker_container {
            // Docker execution mode
            let mut docker_cmd = Command::new("docker");
            docker_cmd
                .arg("exec")
                .arg(container)
                .arg("/opt/kafka/bin/kafka-topics.sh"); // Use full path for reliability
            docker_cmd
        } else {
            // Direct execution mode (kafka-topics.sh must be in PATH)
            // This works when:
            // - Kafka is installed locally (e.g., via Homebrew, apt, etc.)
            // - KAFKA_HOME/bin is in PATH
            // - kafka-topics.sh is available directly
            Command::new("kafka-topics.sh")
        };

        // Convert broker address for Docker mode
        // When running inside container, use internal listener (kafka:9092)
        // instead of external listener (localhost:29092)
        let broker_addr = if self.config.docker_container.is_some() {
            // Convert localhost:29092 → kafka:9092 for Docker mode
            if self.config.brokers.contains("localhost:29092") {
                self.config.brokers.replace("localhost:29092", "kafka:9092")
            } else if self.config.brokers.contains("127.0.0.1:29092") {
                self.config.brokers.replace("127.0.0.1:29092", "kafka:9092")
            } else {
                // If already using kafka:9092 or other format, use as-is
                self.config.brokers.clone()
            }
        } else {
            // Direct mode: use broker address as-is
            self.config.brokers.clone()
        };

        cmd.arg("--bootstrap-server").arg(&broker_addr);
        cmd
    }

    /// Execute command with timeout
    async fn execute_command(&self, mut cmd: Command) -> Result<(), KafkaCliError> {
        let output = tokio::time::timeout(self.config.timeout, async {
            tokio::task::spawn_blocking(move || cmd.output())
                .await
                .map_err(|e| KafkaCliError::ExecutionError(format!("Task join error: {}", e)))?
                .map_err(|e| {
                    KafkaCliError::ExecutionError(format!("Command execution error: {}", e))
                })
        })
        .await
        .map_err(|_| KafkaCliError::Timeout)??;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let stdout = String::from_utf8_lossy(&output.stdout);

            // Check for specific error conditions
            let error_msg = format!("{} {}", stderr, stdout);
            if error_msg.contains("already exists") || error_msg.contains("TopicExistsException") {
                return Err(KafkaCliError::TopicAlreadyExists(
                    "Topic already exists".to_string(),
                ));
            }
            if error_msg.contains("does not exist")
                || error_msg.contains("UnknownTopicOrPartitionException")
            {
                return Err(KafkaCliError::TopicNotFound("Topic not found".to_string()));
            }

            return Err(KafkaCliError::ExecutionError(format!(
                "Command failed: {}",
                error_msg
            )));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_config_default() {
        let config = KafkaCliConfig::default();
        assert_eq!(config.brokers, "localhost:9092");
        assert_eq!(config.max_retries, 3);
    }

    #[tokio::test]
    async fn test_validation() {
        let config = KafkaCliConfig::default();
        let cli = KafkaCli::new(config);

        // Empty topic name
        let result = cli.create_topic("", 1, 1).await;
        assert!(matches!(result, Err(KafkaCliError::InvalidConfig(_))));

        // Invalid partitions
        let result = cli.create_topic("test", 0, 1).await;
        assert!(matches!(result, Err(KafkaCliError::InvalidConfig(_))));

        // Invalid replication
        let result = cli.create_topic("test", 1, 0).await;
        assert!(matches!(result, Err(KafkaCliError::InvalidConfig(_))));
    }
}
