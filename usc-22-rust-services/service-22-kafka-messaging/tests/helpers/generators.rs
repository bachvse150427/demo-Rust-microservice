//! Test data generators
//!
//! Generate test data for topics, schemas, messages, consumer groups, etc.
//! All generators produce unique identifiers with correlation IDs for traceability.

use std::collections::HashMap;
use uuid::Uuid;

/// Generate unique topic name with correlation ID
///
/// # Arguments
/// * `prefix` - Optional prefix (default: "test-topic")
///
/// # Returns
/// Unique topic name in format: `{prefix}-{uuid}`
///
/// # Example
/// ```
/// let name = generate_topic_name(Some("my-topic"));
/// // Returns: "my-topic-01936d8a-7890-7890-8901-234567890123"
/// ```
pub fn generate_topic_name(prefix: Option<&str>) -> String {
    let prefix = prefix.unwrap_or("test-topic");
    let uuid = Uuid::now_v7();
    format!("{}-{}", prefix, uuid)
}

/// Generate unique schema subject with correlation ID
///
/// # Arguments
/// * `prefix` - Optional prefix (default: "test-subject")
///
/// # Returns
/// Unique schema subject in format: `{prefix}-{uuid}`
pub fn generate_schema_subject(prefix: Option<&str>) -> String {
    let prefix = prefix.unwrap_or("test-subject");
    let uuid = Uuid::now_v7();
    format!("{}-{}", prefix, uuid)
}

/// Generate unique consumer group name with correlation ID
///
/// # Arguments
/// * `prefix` - Optional prefix (default: "test-group")
///
/// # Returns
/// Unique consumer group name in format: `{prefix}-{uuid}`
pub fn generate_consumer_group_name(prefix: Option<&str>) -> String {
    let prefix = prefix.unwrap_or("test-group");
    let uuid = Uuid::now_v7();
    format!("{}-{}", prefix, uuid)
}

/// Generate unique processor ID with correlation ID
///
/// # Arguments
/// * `prefix` - Optional prefix (default: "test-processor")
///
/// # Returns
/// Unique processor ID in format: `{prefix}-{uuid}`
pub fn generate_processor_id(prefix: Option<&str>) -> String {
    let prefix = prefix.unwrap_or("test-processor");
    let uuid = Uuid::now_v7();
    format!("{}-{}", prefix, uuid)
}

/// Generate test topic configs
///
/// # Returns
/// HashMap with default topic configuration
pub fn generate_topic_configs() -> HashMap<String, String> {
    let mut configs = HashMap::new();
    configs.insert("retention.ms".to_string(), "604800000".to_string());
    configs.insert("compression.type".to_string(), "snappy".to_string());
    configs
}

/// Generate test AVRO schema
///
/// # Returns
/// Valid AVRO schema as JSON string
pub fn generate_avro_schema() -> String {
    r#"{
        "type": "record",
        "name": "TestEvent",
        "fields": [
            {"name": "id", "type": "string"},
            {"name": "timestamp", "type": "long"}
        ]
    }"#
    .to_string()
}

/// Generate test JSON schema
///
/// # Returns
/// Valid JSON schema as string
pub fn generate_json_schema() -> String {
    r#"{
        "type": "object",
        "properties": {
            "id": {"type": "string"},
            "timestamp": {"type": "number"}
        },
        "required": ["id", "timestamp"]
    }"#
    .to_string()
}

/// Generate test message key with correlation ID
///
/// # Arguments
/// * `prefix` - Optional prefix (default: "key")
///
/// # Returns
/// Unique message key in format: `{prefix}-{uuid}`
pub fn generate_message_key(prefix: Option<&str>) -> String {
    let prefix = prefix.unwrap_or("key");
    let uuid = Uuid::now_v7();
    format!("{}-{}", prefix, uuid)
}

/// Generate test message value
///
/// # Arguments
/// * `size` - Optional size in bytes (default: 100)
///
/// # Returns
/// Vector of bytes with specified size
pub fn generate_message_value(size: Option<usize>) -> Vec<u8> {
    let size = size.unwrap_or(100);
    vec![0u8; size]
}

/// Generate test message headers with correlation ID
///
/// # Returns
/// HashMap with standard test headers including correlation-id
pub fn generate_message_headers() -> HashMap<String, String> {
    let mut headers = HashMap::new();
    headers.insert("correlation-id".to_string(), Uuid::now_v7().to_string());
    headers.insert("source-service".to_string(), "test-service".to_string());
    headers.insert("timestamp".to_string(), chrono::Utc::now().to_rfc3339());
    headers
}

/// Generate batch of test messages
///
/// # Arguments
/// * `count` - Number of messages to generate
/// * `topic` - Topic name for all messages
///
/// # Returns
/// Vector of tuples: (topic, key, value)
pub fn generate_message_batch(count: usize, topic: &str) -> Vec<(String, Option<String>, Vec<u8>)> {
    (0..count)
        .map(|i| {
            (
                topic.to_string(),
                Some(generate_message_key(Some("batch-key"))),
                format!("batch-message-{}", i).into_bytes(),
            )
        })
        .collect()
}

/// Generate test consumer group config
///
/// # Returns
/// HashMap with default consumer group configuration
pub fn generate_consumer_group_config() -> HashMap<String, String> {
    let mut config = HashMap::new();
    config.insert("auto.offset.reset".to_string(), "earliest".to_string());
    config.insert("enable.auto.commit".to_string(), "true".to_string());
    config
}

/// Generate test stream processor config
///
/// # Returns
/// JSON string with processor configuration
pub fn generate_processor_config() -> String {
    r#"{
        "state.store": "rocksdb"
    }"#
    .to_string()
}

/// Generate test processor dependencies
///
/// # Returns
/// Vector of processor dependency IDs
pub fn generate_processor_dependencies() -> Vec<String> {
    vec![
        generate_processor_id(Some("dep-processor")),
        generate_processor_id(Some("dep-processor")),
    ]
}

/// Generate deterministic test UUID bytes from a name (hash-based)
///
/// Creates a predictable 16-byte array by hashing the name.
/// Useful for unit tests where we need deterministic IDs from strings.
///
/// # Arguments
/// * `name` - Name to hash into UUID bytes
///
/// # Returns
/// 16-byte vector derived from name hash
///
/// # Example
/// ```
/// let uuid_bytes = test_uuid_bytes("user-123");
/// assert_eq!(uuid_bytes.len(), 16);
/// ```
pub fn test_uuid_bytes(name: &str) -> Vec<u8> {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    let mut hasher = DefaultHasher::new();
    name.hash(&mut hasher);
    let hash = hasher.finish();

    let mut bytes = vec![0u8; 16];
    bytes[0..8].copy_from_slice(&hash.to_be_bytes());
    bytes[8..16].copy_from_slice(&hash.to_le_bytes());
    bytes
}

/// Generate deterministic test UUID bytes from a seed number
///
/// Creates a predictable 16-byte array filled with the seed value.
/// Useful for unit tests where we need simple deterministic IDs.
///
/// # Arguments
/// * `seed` - Seed value (0-255)
///
/// # Returns
/// 16-byte vector filled with seed value
///
/// # Example
/// ```
/// let uuid_bytes = test_uuid_bytes_seed(42);
/// assert_eq!(uuid_bytes.len(), 16);
/// assert_eq!(uuid_bytes[0], 42);
/// ```
pub fn test_uuid_bytes_seed(seed: u8) -> Vec<u8> {
    vec![seed; 16]
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn test_generate_topic_name_uniqueness() {
        let mut names = HashSet::new();
        for _ in 0..100 {
            let name = generate_topic_name(None);
            assert!(!names.contains(&name), "Duplicate topic name generated");
            names.insert(name);
        }
    }

    #[test]
    fn test_generate_topic_name_with_prefix() {
        let name = generate_topic_name(Some("my-topic"));
        assert!(name.starts_with("my-topic-"));
    }

    #[test]
    fn test_generate_schema_subject_uniqueness() {
        let mut subjects = HashSet::new();
        for _ in 0..100 {
            let subject = generate_schema_subject(None);
            assert!(
                !subjects.contains(&subject),
                "Duplicate schema subject generated"
            );
            subjects.insert(subject);
        }
    }

    #[test]
    fn test_generate_consumer_group_name_uniqueness() {
        let mut names = HashSet::new();
        for _ in 0..100 {
            let name = generate_consumer_group_name(None);
            assert!(
                !names.contains(&name),
                "Duplicate consumer group name generated"
            );
            names.insert(name);
        }
    }

    #[test]
    fn test_generate_processor_id_uniqueness() {
        let mut ids = HashSet::new();
        for _ in 0..100 {
            let id = generate_processor_id(None);
            assert!(!ids.contains(&id), "Duplicate processor ID generated");
            ids.insert(id);
        }
    }

    #[test]
    fn test_generate_message_key_uniqueness() {
        let mut keys = HashSet::new();
        for _ in 0..100 {
            let key = generate_message_key(None);
            assert!(!keys.contains(&key), "Duplicate message key generated");
            keys.insert(key);
        }
    }

    #[test]
    fn test_generate_message_value_size() {
        let value = generate_message_value(Some(50));
        assert_eq!(value.len(), 50);

        let value_default = generate_message_value(None);
        assert_eq!(value_default.len(), 100);
    }

    #[test]
    fn test_generate_message_headers_has_correlation_id() {
        let headers = generate_message_headers();
        assert!(headers.contains_key("correlation-id"));
        assert!(headers.contains_key("source-service"));
        assert!(headers.contains_key("timestamp"));
    }

    #[test]
    fn test_generate_message_batch() {
        let batch = generate_message_batch(5, "test-topic");
        assert_eq!(batch.len(), 5);

        for (topic, key, value) in batch {
            assert_eq!(topic, "test-topic");
            assert!(key.is_some());
            assert!(!value.is_empty());
        }
    }

    #[test]
    fn test_generate_topic_configs() {
        let configs = generate_topic_configs();
        assert!(configs.contains_key("retention.ms"));
        assert!(configs.contains_key("compression.type"));
    }

    #[test]
    fn test_generate_avro_schema() {
        let schema = generate_avro_schema();
        assert!(schema.contains("TestEvent"));
        assert!(schema.contains("id"));
        assert!(schema.contains("timestamp"));
    }

    #[test]
    fn test_generate_json_schema() {
        let schema = generate_json_schema();
        assert!(schema.contains("object"));
        assert!(schema.contains("id"));
        assert!(schema.contains("timestamp"));
    }

    #[test]
    fn test_generate_consumer_group_config() {
        let config = generate_consumer_group_config();
        assert!(config.contains_key("auto.offset.reset"));
        assert!(config.contains_key("enable.auto.commit"));
    }

    #[test]
    fn test_generate_processor_config() {
        let config = generate_processor_config();
        assert!(config.contains("rocksdb"));
    }

    #[test]
    fn test_generate_processor_dependencies() {
        let deps = generate_processor_dependencies();
        assert_eq!(deps.len(), 2);
        assert_ne!(deps[0], deps[1]); // Should be unique
    }

    #[test]
    fn test_test_uuid_bytes() {
        let bytes = test_uuid_bytes("user-123");
        assert_eq!(bytes.len(), 16);

        // Test deterministic
        let bytes2 = test_uuid_bytes("user-123");
        assert_eq!(bytes, bytes2);

        // Different names produce different bytes
        let bytes3 = test_uuid_bytes("user-456");
        assert_ne!(bytes, bytes3);
    }

    #[test]
    fn test_test_uuid_bytes_seed() {
        let bytes = test_uuid_bytes_seed(42);
        assert_eq!(bytes.len(), 16);
        assert_eq!(bytes[0], 42);
        assert_eq!(bytes[15], 42);

        // Test deterministic
        let bytes2 = test_uuid_bytes_seed(42);
        assert_eq!(bytes, bytes2);
    }
}
