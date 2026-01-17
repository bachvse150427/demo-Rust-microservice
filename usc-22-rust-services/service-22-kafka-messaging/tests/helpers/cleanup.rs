//! Test Cleanup Utilities
//!
//! Global registry for tracking and cleaning up test resources.
//!
//! ## Design
//! - Uses OnceLock + Mutex for thread-safe global registry
//! - Tracks topics, schemas, consumer groups, processors
//! - Provides registration and cleanup functions
//! - Supports test isolation via clear_cleanup_registry()

use std::collections::HashSet;
use std::sync::OnceLock;
use tokio::sync::Mutex;

/// Global registry of test resources to clean up
fn get_cleanup_registry() -> &'static Mutex<CleanupRegistry> {
    static REGISTRY: OnceLock<Mutex<CleanupRegistry>> = OnceLock::new();
    REGISTRY.get_or_init(|| {
        Mutex::new(CleanupRegistry {
            topics: HashSet::new(),
            schemas: HashSet::new(),
            consumer_groups: HashSet::new(),
            processors: HashSet::new(),
        })
    })
}

/// Registry for tracking test resources that need cleanup
struct CleanupRegistry {
    topics: HashSet<String>,
    schemas: HashSet<String>,
    consumer_groups: HashSet<String>,
    processors: HashSet<String>,
}

/// Registers a topic for cleanup after test completion.
///
/// # Arguments
/// * `topic_name` - Name of the topic to clean up
///
/// # Example
/// ```
/// register_topic_for_cleanup("test-topic-123".to_string()).await;
/// ```
pub async fn register_topic_for_cleanup(topic_name: String) {
    let mut registry = get_cleanup_registry().lock().await;
    registry.topics.insert(topic_name);
}

/// Registers a schema for cleanup after test completion.
///
/// # Arguments
/// * `subject` - Schema subject to clean up
///
/// # Example
/// ```
/// register_schema_for_cleanup("test-schema-subject".to_string()).await;
/// ```
pub async fn register_schema_for_cleanup(subject: String) {
    let mut registry = get_cleanup_registry().lock().await;
    registry.schemas.insert(subject);
}

/// Registers a consumer group for cleanup after test completion.
///
/// # Arguments
/// * `group_name` - Consumer group name to clean up
///
/// # Example
/// ```
/// register_consumer_group_for_cleanup("test-group-123".to_string()).await;
/// ```
pub async fn register_consumer_group_for_cleanup(group_name: String) {
    let mut registry = get_cleanup_registry().lock().await;
    registry.consumer_groups.insert(group_name);
}

/// Registers a processor for cleanup after test completion.
///
/// # Arguments
/// * `processor_id` - Processor ID to clean up
///
/// # Example
/// ```
/// register_processor_for_cleanup("test-processor-123".to_string()).await;
/// ```
pub async fn register_processor_for_cleanup(processor_id: String) {
    let mut registry = get_cleanup_registry().lock().await;
    registry.processors.insert(processor_id);
}

/// Cleans up all registered resources.
///
/// Note: Actual cleanup requires service clients.
/// In real implementation, this would:
/// 1. Connect to gRPC service
/// 2. Delete all registered topics
/// 3. Delete all registered schemas
/// 4. Delete all registered consumer groups
/// 5. Delete all registered processors
///
/// # Example
/// ```
/// cleanup_all_resources().await;
/// ```
pub async fn cleanup_all_resources() {
    let registry = get_cleanup_registry().lock().await;

    tracing::debug!(
        "Cleanup registry: {} topics, {} schemas, {} groups, {} processors",
        registry.topics.len(),
        registry.schemas.len(),
        registry.consumer_groups.len(),
        registry.processors.len()
    );

    // TODO: Implement actual cleanup with gRPC clients
    // This is a placeholder for the cleanup logic
}

/// Clears the cleanup registry (for test isolation).
///
/// Should be called at the start of each test to ensure
/// resources from previous tests don't interfere.
///
/// # Example
/// ```
/// clear_cleanup_registry().await;
/// ```
pub async fn clear_cleanup_registry() {
    let mut registry = get_cleanup_registry().lock().await;
    registry.topics.clear();
    registry.schemas.clear();
    registry.consumer_groups.clear();
    registry.processors.clear();
}

/// Gets all registered topics.
///
/// # Returns
/// Vector of topic names registered for cleanup
///
/// # Example
/// ```
/// let topics = get_registered_topics().await;
/// assert_eq!(topics.len(), 3);
/// ```
pub async fn get_registered_topics() -> Vec<String> {
    let registry = get_cleanup_registry().lock().await;
    registry.topics.iter().cloned().collect()
}

/// Gets all registered schemas.
///
/// # Returns
/// Vector of schema subjects registered for cleanup
///
/// # Example
/// ```
/// let schemas = get_registered_schemas().await;
/// assert_eq!(schemas.len(), 2);
/// ```
pub async fn get_registered_schemas() -> Vec<String> {
    let registry = get_cleanup_registry().lock().await;
    registry.schemas.iter().cloned().collect()
}

/// Gets all registered consumer groups.
///
/// # Returns
/// Vector of consumer group names registered for cleanup
///
/// # Example
/// ```
/// let groups = get_registered_consumer_groups().await;
/// assert_eq!(groups.len(), 1);
/// ```
pub async fn get_registered_consumer_groups() -> Vec<String> {
    let registry = get_cleanup_registry().lock().await;
    registry.consumer_groups.iter().cloned().collect()
}

/// Gets all registered processors.
///
/// # Returns
/// Vector of processor IDs registered for cleanup
///
/// # Example
/// ```
/// let processors = get_registered_processors().await;
/// assert_eq!(processors.len(), 4);
/// ```
pub async fn get_registered_processors() -> Vec<String> {
    let registry = get_cleanup_registry().lock().await;
    registry.processors.iter().cloned().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_register_topic_for_cleanup() {
        clear_cleanup_registry().await;

        register_topic_for_cleanup("test-topic-1".to_string()).await;
        register_topic_for_cleanup("test-topic-2".to_string()).await;

        let topics = get_registered_topics().await;
        assert!(
            topics.len() >= 2,
            "Expected at least 2 topics, got {}",
            topics.len()
        );
        assert!(topics.contains(&"test-topic-1".to_string()));
        assert!(topics.contains(&"test-topic-2".to_string()));

        clear_cleanup_registry().await;
    }

    #[tokio::test]
    async fn test_register_schema_for_cleanup() {
        clear_cleanup_registry().await;

        register_schema_for_cleanup("test-schema-1".to_string()).await;
        register_schema_for_cleanup("test-schema-2".to_string()).await;

        let schemas = get_registered_schemas().await;
        assert!(
            schemas.len() >= 2,
            "Expected at least 2 schemas, got {}",
            schemas.len()
        );
        assert!(schemas.contains(&"test-schema-1".to_string()));
        assert!(schemas.contains(&"test-schema-2".to_string()));

        clear_cleanup_registry().await;
    }

    #[tokio::test]
    async fn test_register_consumer_group_for_cleanup() {
        clear_cleanup_registry().await;

        register_consumer_group_for_cleanup("test-group-1".to_string()).await;
        register_consumer_group_for_cleanup("test-group-2".to_string()).await;

        let groups = get_registered_consumer_groups().await;
        assert!(
            groups.len() >= 2,
            "Expected at least 2 groups, got {}",
            groups.len()
        );
        assert!(groups.contains(&"test-group-1".to_string()));
        assert!(groups.contains(&"test-group-2".to_string()));

        clear_cleanup_registry().await;
    }

    #[tokio::test]
    async fn test_register_processor_for_cleanup() {
        clear_cleanup_registry().await;

        register_processor_for_cleanup("test-processor-1".to_string()).await;
        register_processor_for_cleanup("test-processor-2".to_string()).await;

        let processors = get_registered_processors().await;
        assert!(
            processors.len() >= 2,
            "Expected at least 2 processors, got {}",
            processors.len()
        );
        assert!(processors.contains(&"test-processor-1".to_string()));
        assert!(processors.contains(&"test-processor-2".to_string()));

        clear_cleanup_registry().await;
    }

    #[tokio::test]
    async fn test_clear_cleanup_registry() {
        clear_cleanup_registry().await;

        register_topic_for_cleanup("test-topic-clear".to_string()).await;
        register_schema_for_cleanup("test-schema-clear".to_string()).await;
        register_consumer_group_for_cleanup("test-group-clear".to_string()).await;
        register_processor_for_cleanup("test-processor-clear".to_string()).await;

        let topics = get_registered_topics().await;
        assert!(topics.contains(&"test-topic-clear".to_string()));

        clear_cleanup_registry().await;

        let topics = get_registered_topics().await;
        let schemas = get_registered_schemas().await;
        let groups = get_registered_consumer_groups().await;
        let processors = get_registered_processors().await;

        assert_eq!(topics.len(), 0);
        assert_eq!(schemas.len(), 0);
        assert_eq!(groups.len(), 0);
        assert_eq!(processors.len(), 0);
    }

    #[tokio::test]
    async fn test_duplicate_registration() {
        clear_cleanup_registry().await;

        register_topic_for_cleanup("test-topic-dup".to_string()).await;
        register_topic_for_cleanup("test-topic-dup".to_string()).await;

        let topics = get_registered_topics().await;
        let dup_count = topics.iter().filter(|t| *t == "test-topic-dup").count();
        assert_eq!(dup_count, 1, "HashSet should prevent duplicates");

        clear_cleanup_registry().await;
    }

    #[tokio::test]
    async fn test_cleanup_all_resources() {
        clear_cleanup_registry().await;

        register_topic_for_cleanup("test-topic-cleanup".to_string()).await;
        register_schema_for_cleanup("test-schema-cleanup".to_string()).await;

        // Should not panic
        cleanup_all_resources().await;

        clear_cleanup_registry().await;
    }
}
