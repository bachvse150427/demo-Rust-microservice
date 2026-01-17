//! Unit tests for repository helper functions
//!
//! Tests encode_protobuf and decode_protobuf helper functions.

use service_22_kafka_messaging::application::repository::{decode_protobuf, encode_protobuf};
use service_22_kafka_messaging::generated::usc::kafka::v1 as proto;
use std::collections::HashMap;

// ============================================================================
// encode_protobuf Tests
// ============================================================================

#[test]
fn test_encode_simple_message() {
    // Create a simple proto message
    let mut configs = HashMap::new();
    configs.insert("retention.ms".to_string(), "86400000".to_string());
    configs.insert("compression.type".to_string(), "gzip".to_string());

    let message = proto::TopicConfigs { configs };

    // Encode
    let result = encode_protobuf(&message);

    // Verify
    assert!(result.is_ok());
    let bytes = result.unwrap();
    assert!(!bytes.is_empty());
}

#[test]
fn test_encode_empty_message() {
    // Create empty proto message
    let message = proto::TopicConfigs {
        configs: HashMap::new(),
    };

    // Encode
    let result = encode_protobuf(&message);

    // Verify - empty message should encode successfully
    assert!(result.is_ok());
    // Empty map encodes to 0 bytes in protobuf (no fields to encode)
}

#[test]
fn test_encode_message_with_map_fields() {
    // Create message with map fields
    let mut parameters = HashMap::new();
    parameters.insert("window.size".to_string(), "60000".to_string());
    parameters.insert("grace.period".to_string(), "5000".to_string());
    parameters.insert("max.records".to_string(), "1000".to_string());

    let message = proto::ProcessorParameters { parameters };

    // Encode
    let result = encode_protobuf(&message);

    // Verify
    assert!(result.is_ok());
    let bytes = result.unwrap();
    assert!(!bytes.is_empty());
}

// ============================================================================
// decode_protobuf Tests
// ============================================================================

#[test]
fn test_decode_valid_bytes() {
    // Create and encode a message
    let mut configs = HashMap::new();
    configs.insert("retention.ms".to_string(), "86400000".to_string());
    configs.insert("compression.type".to_string(), "gzip".to_string());

    let original = proto::TopicConfigs {
        configs: configs.clone(),
    };
    let bytes = encode_protobuf(&original).unwrap();

    // Decode
    let result = decode_protobuf::<proto::TopicConfigs>(&bytes);

    // Verify
    assert!(result.is_ok());
    let decoded = result.unwrap();
    assert_eq!(decoded.configs.len(), 2);
    assert_eq!(
        decoded.configs.get("retention.ms"),
        Some(&"86400000".to_string())
    );
    assert_eq!(
        decoded.configs.get("compression.type"),
        Some(&"gzip".to_string())
    );
}

#[test]
fn test_decode_invalid_bytes() {
    // Invalid protobuf bytes
    let invalid_bytes = vec![0xFF, 0xFF, 0xFF, 0xFF];

    // Decode
    let result = decode_protobuf::<proto::TopicConfigs>(&invalid_bytes);

    // Verify - should return error
    assert!(result.is_err());
    let error = result.unwrap_err();
    assert!(error.to_string().contains("Failed to decode protobuf"));
}

#[test]
fn test_decode_empty_bytes() {
    // Empty bytes
    let empty_bytes: Vec<u8> = vec![];

    // Decode
    let result = decode_protobuf::<proto::TopicConfigs>(&empty_bytes);

    // Verify - should succeed (empty message is valid)
    assert!(result.is_ok());
    let decoded = result.unwrap();
    assert_eq!(decoded.configs.len(), 0);
}

#[test]
fn test_decode_truncated_bytes() {
    // Create and encode a message with multiple fields
    let mut configs = HashMap::new();
    configs.insert("key1".to_string(), "value1".to_string());
    configs.insert("key2".to_string(), "value2".to_string());
    configs.insert("key3".to_string(), "value3".to_string());

    let original = proto::TopicConfigs { configs };
    let bytes = encode_protobuf(&original).unwrap();

    // Truncate to just 2 bytes (definitely invalid)
    let truncated = &bytes[..2.min(bytes.len())];

    // Decode
    let result = decode_protobuf::<proto::TopicConfigs>(truncated);

    // Verify - truncated bytes may decode successfully (protobuf is lenient)
    // or may fail depending on where truncation occurs
    // Just verify it doesn't panic
    let _ = result;
}

// ============================================================================
// Roundtrip Tests (encode → decode = original)
// ============================================================================

#[test]
fn test_roundtrip_topic_configs() {
    // Create original message
    let mut configs = HashMap::new();
    configs.insert("retention.ms".to_string(), "86400000".to_string());
    configs.insert("compression.type".to_string(), "gzip".to_string());
    configs.insert("max.message.bytes".to_string(), "1048576".to_string());

    let original = proto::TopicConfigs {
        configs: configs.clone(),
    };

    // Encode
    let bytes = encode_protobuf(&original).unwrap();

    // Decode
    let decoded = decode_protobuf::<proto::TopicConfigs>(&bytes).unwrap();

    // Verify - decoded should equal original
    assert_eq!(decoded.configs.len(), original.configs.len());
    for (key, value) in &original.configs {
        assert_eq!(decoded.configs.get(key), Some(value));
    }
}

#[test]
fn test_roundtrip_processor_parameters() {
    // Create original message
    let mut parameters = HashMap::new();
    parameters.insert("window.size".to_string(), "60000".to_string());
    parameters.insert("grace.period".to_string(), "5000".to_string());
    parameters.insert("max.records".to_string(), "1000".to_string());
    parameters.insert("commit.interval".to_string(), "30000".to_string());

    let original = proto::ProcessorParameters {
        parameters: parameters.clone(),
    };

    // Encode
    let bytes = encode_protobuf(&original).unwrap();

    // Decode
    let decoded = decode_protobuf::<proto::ProcessorParameters>(&bytes).unwrap();

    // Verify - decoded should equal original
    assert_eq!(decoded.parameters.len(), original.parameters.len());
    for (key, value) in &original.parameters {
        assert_eq!(decoded.parameters.get(key), Some(value));
    }
}

#[test]
fn test_roundtrip_empty_message() {
    // Create empty message
    let original = proto::TopicConfigs {
        configs: HashMap::new(),
    };

    // Encode
    let bytes = encode_protobuf(&original).unwrap();

    // Decode
    let decoded = decode_protobuf::<proto::TopicConfigs>(&bytes).unwrap();

    // Verify - decoded should equal original (empty)
    assert_eq!(decoded.configs.len(), 0);
}

// ============================================================================
// Edge Cases
// ============================================================================

#[test]
fn test_encode_decode_large_message() {
    // Create large message with many entries
    let mut configs = HashMap::new();
    for i in 0..1000 {
        configs.insert(format!("key-{}", i), format!("value-{}", i));
    }

    let original = proto::TopicConfigs { configs };

    // Encode
    let bytes = encode_protobuf(&original).unwrap();

    // Decode
    let decoded = decode_protobuf::<proto::TopicConfigs>(&bytes).unwrap();

    // Verify
    assert_eq!(decoded.configs.len(), 1000);
    assert_eq!(decoded.configs.get("key-0"), Some(&"value-0".to_string()));
    assert_eq!(
        decoded.configs.get("key-999"),
        Some(&"value-999".to_string())
    );
}

#[test]
fn test_encode_decode_unicode_strings() {
    // Create message with unicode strings
    let mut configs = HashMap::new();
    configs.insert("name".to_string(), "测试主题".to_string());
    configs.insert("description".to_string(), "これはテストです".to_string());
    configs.insert("owner".to_string(), "사용자".to_string());

    let original = proto::TopicConfigs { configs };

    // Encode
    let bytes = encode_protobuf(&original).unwrap();

    // Decode
    let decoded = decode_protobuf::<proto::TopicConfigs>(&bytes).unwrap();

    // Verify - unicode strings preserved
    assert_eq!(decoded.configs.get("name"), Some(&"测试主题".to_string()));
    assert_eq!(
        decoded.configs.get("description"),
        Some(&"これはテストです".to_string())
    );
    assert_eq!(decoded.configs.get("owner"), Some(&"사용자".to_string()));
}

#[test]
fn test_encode_decode_special_characters() {
    // Create message with special characters
    let mut configs = HashMap::new();
    configs.insert("key1".to_string(), "value with spaces".to_string());
    configs.insert("key2".to_string(), "value\nwith\nnewlines".to_string());
    configs.insert("key3".to_string(), "value\twith\ttabs".to_string());
    configs.insert("key4".to_string(), r#"value"with"quotes"#.to_string());

    let original = proto::TopicConfigs { configs };

    // Encode
    let bytes = encode_protobuf(&original).unwrap();

    // Decode
    let decoded = decode_protobuf::<proto::TopicConfigs>(&bytes).unwrap();

    // Verify - special characters preserved
    assert_eq!(
        decoded.configs.get("key1"),
        Some(&"value with spaces".to_string())
    );
    assert_eq!(
        decoded.configs.get("key2"),
        Some(&"value\nwith\nnewlines".to_string())
    );
    assert_eq!(
        decoded.configs.get("key3"),
        Some(&"value\twith\ttabs".to_string())
    );
    assert_eq!(
        decoded.configs.get("key4"),
        Some(&r#"value"with"quotes"#.to_string())
    );
}
