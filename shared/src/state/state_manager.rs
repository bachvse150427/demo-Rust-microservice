//! Distributed State Manager
//!
//! Manages cross-service state synchronization via Kafka events.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::RwLock;

use super::{
    AckStatus, ChangeType, ConflictStrategy, DistributedLock, LockConfig, StateAckEvent,
    StateChangeEvent, VersionVector,
};

/// State manager errors
#[derive(Debug, Error)]
pub enum StateError {
    #[error("Kafka error: {0}")]
    KafkaError(String),
    #[error("Serialization error: {0}")]
    SerializationError(String),
    #[error("Conflict detected: {0}")]
    ConflictDetected(String),
    #[error("Lock error: {0}")]
    LockError(String),
    #[error("State not found: {0}")]
    NotFound(String),
}

/// State manager configuration
#[derive(Debug, Clone)]
pub struct StateManagerConfig {
    /// Service ID
    pub service_id: String,
    /// Node ID
    pub node_id: String,
    /// Kafka brokers
    pub kafka_brokers: String,
    /// Consumer group ID
    pub consumer_group: String,
    /// Conflict resolution strategy
    pub conflict_strategy: ConflictStrategy,
    /// Retry configuration
    pub retry_config: RetryConfig,
    /// Lock configuration
    pub lock_config: LockConfig,
}

impl StateManagerConfig {
    /// Create new config
    pub fn new(service_id: impl Into<String>, node_id: impl Into<String>) -> Self {
        let service_id = service_id.into();
        Self {
            service_id: service_id.clone(),
            node_id: node_id.into(),
            kafka_brokers: "localhost:9092".to_string(),
            consumer_group: format!("{}-state-sync", service_id),
            conflict_strategy: ConflictStrategy::LastWriteWins,
            retry_config: RetryConfig::default(),
            lock_config: LockConfig::default(),
        }
    }

    /// Set Kafka brokers
    pub fn with_kafka_brokers(mut self, brokers: impl Into<String>) -> Self {
        self.kafka_brokers = brokers.into();
        self
    }

    /// Set conflict strategy
    pub fn with_conflict_strategy(mut self, strategy: ConflictStrategy) -> Self {
        self.conflict_strategy = strategy;
        self
    }
}

/// Retry configuration
#[derive(Debug, Clone)]
pub struct RetryConfig {
    /// Maximum retry attempts
    pub max_attempts: u32,
    /// Initial backoff duration
    pub initial_backoff: Duration,
    /// Maximum backoff duration
    pub max_backoff: Duration,
    /// Backoff multiplier
    pub multiplier: f64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(10),
            multiplier: 2.0,
        }
    }
}

impl RetryConfig {
    /// Calculate backoff for attempt
    pub fn backoff_for_attempt(&self, attempt: u32) -> Duration {
        let backoff_ms =
            self.initial_backoff.as_millis() as f64 * self.multiplier.powi(attempt as i32);
        let backoff = Duration::from_millis(backoff_ms as u64);
        backoff.min(self.max_backoff)
    }
}

/// Entity state tracker
#[derive(Debug, Clone)]
struct EntityState {
    version: VersionVector,
    last_updated: chrono::DateTime<chrono::Utc>,
}

/// Distributed state manager
pub struct StateManager {
    config: StateManagerConfig,
    entity_versions: Arc<RwLock<HashMap<String, EntityState>>>,
    lock: DistributedLock,
}

impl StateManager {
    /// Create new state manager
    pub fn new(config: StateManagerConfig) -> Self {
        let lock = DistributedLock::new(config.lock_config.clone(), config.node_id.clone());
        Self {
            config,
            entity_versions: Arc::new(RwLock::new(HashMap::new())),
            lock,
        }
    }

    /// Get entity key
    fn entity_key(entity_type: &str, entity_id: &uuid::Uuid) -> String {
        format!("{}:{}", entity_type, entity_id)
    }

    /// Create state change event
    pub async fn create_event(
        &self,
        entity_type: impl Into<String>,
        entity_id: uuid::Uuid,
        change_type: ChangeType,
        payload: serde_json::Value,
    ) -> StateChangeEvent {
        let entity_type = entity_type.into();
        let key = Self::entity_key(&entity_type, &entity_id);

        let mut versions = self.entity_versions.write().await;
        let state = versions.entry(key).or_insert_with(|| EntityState {
            version: VersionVector::new(),
            last_updated: chrono::Utc::now(),
        });

        state.version.increment(&self.config.node_id);
        state.last_updated = chrono::Utc::now();

        StateChangeEvent::new(
            &self.config.service_id,
            &self.config.node_id,
            entity_type,
            entity_id,
            change_type,
            payload,
        )
        .with_version(state.version.clone())
    }

    /// Publish state change event to Kafka
    pub async fn publish_event(
        &self,
        producer: &crate::kafka::KafkaProducer,
        event: &StateChangeEvent,
    ) -> Result<(), StateError> {
        let topic = event.topic();
        let key = event.key();
        let payload = event
            .to_bytes()
            .map_err(|e| StateError::SerializationError(e.to_string()))?;

        producer
            .publish(&topic, Some(&key), &payload)
            .await
            .map_err(|e| StateError::KafkaError(e.to_string()))?;

        tracing::debug!(
            event_id = %event.event_id,
            topic = %topic,
            "State change event published"
        );

        Ok(())
    }

    /// Process incoming state change event
    pub async fn process_event(
        &self,
        event: &StateChangeEvent,
    ) -> Result<ProcessResult, StateError> {
        let key = Self::entity_key(&event.entity_type, &event.entity_id);
        let mut versions = self.entity_versions.write().await;
        let current_state = versions.get(&key).cloned();

        if let Some(ref state) = current_state {
            if event.version.is_concurrent(&state.version) {
                return self.handle_conflict(event, state).await;
            }
            if !state.version.happens_before(&event.version) {
                return Ok(ProcessResult::Skipped {
                    reason: "Event version is not newer".to_string(),
                });
            }
        }

        let mut new_version = current_state
            .as_ref()
            .map(|s| s.version.clone())
            .unwrap_or_default();
        new_version.merge(&event.version);

        versions.insert(
            key,
            EntityState {
                version: new_version,
                last_updated: chrono::Utc::now(),
            },
        );

        Ok(ProcessResult::Applied)
    }

    async fn handle_conflict(
        &self,
        event: &StateChangeEvent,
        current: &EntityState,
    ) -> Result<ProcessResult, StateError> {
        match self.config.conflict_strategy {
            ConflictStrategy::LastWriteWins => {
                if event.timestamp > current.last_updated {
                    Ok(ProcessResult::Applied)
                } else {
                    Ok(ProcessResult::Skipped {
                        reason: "Local state is newer (LWW)".to_string(),
                    })
                }
            }
            ConflictStrategy::FirstWriteWins => Ok(ProcessResult::Skipped {
                reason: "Local state exists (FWW)".to_string(),
            }),
            _ => Ok(ProcessResult::ConflictDetected {
                local_version: current.version.clone(),
                remote_version: event.version.clone(),
            }),
        }
    }

    /// Create acknowledgment for event
    pub fn create_ack(&self, event: &StateChangeEvent, status: AckStatus) -> StateAckEvent {
        match status {
            AckStatus::Success => StateAckEvent::success(
                event.event_id,
                &self.config.service_id,
                &self.config.node_id,
            ),
            AckStatus::Failed => StateAckEvent::failure(
                event.event_id,
                &self.config.service_id,
                &self.config.node_id,
                "Processing failed",
            ),
            AckStatus::Skipped => {
                let mut ack = StateAckEvent::success(
                    event.event_id,
                    &self.config.service_id,
                    &self.config.node_id,
                );
                ack.status = AckStatus::Skipped;
                ack
            }
        }
    }

    /// Get distributed lock manager
    pub fn lock(&self) -> &DistributedLock {
        &self.lock
    }

    /// Get current version for entity
    pub async fn get_version(
        &self,
        entity_type: &str,
        entity_id: &uuid::Uuid,
    ) -> Option<VersionVector> {
        let key = Self::entity_key(entity_type, entity_id);
        let versions = self.entity_versions.read().await;
        versions.get(&key).map(|s| s.version.clone())
    }

    /// Get config
    pub fn config(&self) -> &StateManagerConfig {
        &self.config
    }
}

/// Result of processing a state change event
#[derive(Debug)]
pub enum ProcessResult {
    Applied,
    Skipped {
        reason: String,
    },
    ConflictDetected {
        local_version: VersionVector,
        remote_version: VersionVector,
    },
}

impl ProcessResult {
    pub fn is_applied(&self) -> bool {
        matches!(self, ProcessResult::Applied)
    }

    pub fn to_ack_status(&self) -> AckStatus {
        match self {
            ProcessResult::Applied => AckStatus::Success,
            ProcessResult::Skipped { .. } => AckStatus::Skipped,
            ProcessResult::ConflictDetected { .. } => AckStatus::Failed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_state_manager_config() {
        let config = StateManagerConfig::new("service-05-wallet", "node-1")
            .with_kafka_brokers("kafka:9092")
            .with_conflict_strategy(ConflictStrategy::LastWriteWins);

        assert_eq!(config.service_id, "service-05-wallet");
        assert_eq!(config.kafka_brokers, "kafka:9092");
    }

    #[test]
    fn test_retry_config_backoff() {
        let config = RetryConfig::default();
        assert_eq!(config.backoff_for_attempt(0), Duration::from_millis(100));
        assert_eq!(config.backoff_for_attempt(1), Duration::from_millis(200));
    }

    #[test]
    fn test_entity_key() {
        let entity_id = uuid::Uuid::now_v7();
        let key = StateManager::entity_key("balance", &entity_id);
        assert!(key.starts_with("balance:"));
        assert!(key.contains(&entity_id.to_string()));
    }

    #[tokio::test]
    async fn test_create_event() {
        let config = StateManagerConfig::new("service-05-wallet", "node-1");
        let manager = StateManager::new(config);
        let entity_id = uuid::Uuid::now_v7();

        let event = manager
            .create_event(
                "balance",
                entity_id,
                ChangeType::Updated,
                serde_json::json!({"amount": 100}),
            )
            .await;

        assert_eq!(event.source_service, "service-05-wallet");
        assert_eq!(event.entity_id, entity_id);
        assert_eq!(event.version.get("node-1"), 1);
    }
}
