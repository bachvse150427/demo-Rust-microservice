//! Integration tests for Kafka Producer operations
//!
//! ⚠️ **KNOWN ISSUE**: Most tests fail due to KafkaAdmin timeout when creating topics.
//! See `tests/KAFKA_ADMIN_FIX_ATTEMPT.md` for details.
//!
//! **Status**: 0/6 tests passing. Tests depend on topic creation which times out.
//!
//! **Workaround**: Pre-create topics using Kafka CLI before running tests.
//!
//! These tests require:
//! - Docker Compose services running (kafka)
//! - Set INTEGRATION_TESTS=true to run
//!
//! Run with:
//! ```bash
//! INTEGRATION_TESTS=true cargo test --test integration kafka::producer -- --ignored
//! ```

#[cfg(test)]
mod tests {
    use crate::helpers::database::{get_test_kafka_brokers, should_run_integration_tests};
    use service_22_kafka_messaging::infrastructure::{get_producer, KafkaAdmin};
    use tokio::time::{sleep, Duration};

    #[tokio::test]
    #[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
    async fn test_producer_publish_message() {
        // Skip if integration tests not enabled
        if !should_run_integration_tests() {
            println!("Skipping integration test. Set INTEGRATION_TESTS=true to run.");
            return;
        }

        let brokers = get_test_kafka_brokers();
        let broker_string = brokers.join(",");

        // Create topic first using KafkaAdmin (more reliable than auto-create)
        let topic = format!("test-producer-topic-{}", uuid::Uuid::now_v7());
        println!("🔵 Creating topic: {}", topic);
        let admin = KafkaAdmin::new_with_cli_fallback(
            &broker_string,
            Some("usc-kafka-broker-1".to_string()),
        )
        .expect("Failed to create KafkaAdmin");
        let create_result = admin.create_topic(&topic, 1, 1).await;
        if let Err(e) = &create_result {
            eprintln!("❌ Failed to create topic '{}': {:?}", topic, e);
        }
        assert!(
            create_result.is_ok(),
            "Create topic should succeed. Error: {:?}",
            create_result.err()
        );

        // Verify topic exists using CLI (more reliable than rdkafka in KRaft mode)
        println!("🔵 Verifying topic exists: {}", topic);
        let cli = service_22_kafka_messaging::infrastructure::KafkaCli::new(
            service_22_kafka_messaging::infrastructure::KafkaCliConfig {
                brokers: broker_string.clone(),
                docker_container: Some("usc-kafka-broker-1".to_string()),
                ..Default::default()
            },
        );
        let topic_exists = cli
            .topic_exists(&topic)
            .await
            .expect("Failed to check topic existence via CLI");
        assert!(topic_exists, "Topic should exist after creation");
        println!("✅ Topic verified via CLI: {}", topic);

        // Wait for topic to be ready (metadata propagation)
        // Increased wait time to ensure metadata is fully propagated in KRaft mode
        println!("🔵 Waiting for topic metadata propagation...");
        sleep(Duration::from_millis(3000)).await;

        // Create producer from pool
        let producer = get_producer(&broker_string)
            .await
            .expect("Failed to create Kafka producer");

        // Wait for producer to fetch metadata and be ready
        // Increased wait time for KRaft mode metadata propagation
        // Producer needs time to discover topic metadata
        println!("🔵 Waiting for producer metadata fetch...");
        sleep(Duration::from_millis(3000)).await;

        // Publish test message
        let key = Some("test-key");
        let value = b"test message value";

        let result = producer.publish(&topic, key, value).await;

        // Assert success (or provide helpful error message)
        if let Err(e) = &result {
            eprintln!("Publish failed: {:?}. Note: If auto-create topics is disabled, create topic first using KafkaAdmin.", e);
        }
        assert!(
            result.is_ok(),
            "Publish message should succeed. Error: {:?}",
            result.err()
        );
    }

    #[tokio::test]
    #[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
    async fn test_producer_publish_with_metadata() {
        // Skip if integration tests not enabled
        if !should_run_integration_tests() {
            println!("Skipping integration test. Set INTEGRATION_TESTS=true to run.");
            return;
        }

        let brokers = get_test_kafka_brokers();
        let broker_string = brokers.join(",");

        // Create topic first using KafkaAdmin
        let topic = format!("test-producer-metadata-{}", uuid::Uuid::now_v7());
        let admin = KafkaAdmin::new_with_cli_fallback(
            &broker_string,
            Some("usc-kafka-broker-1".to_string()),
        )
        .expect("Failed to create KafkaAdmin");

        let create_result = admin.create_topic(&topic, 1, 1).await;
        assert!(create_result.is_ok(), "Create topic should succeed");

        // Wait for topic to be ready (metadata propagation)
        // Increased wait time for KRaft mode
        sleep(Duration::from_millis(2000)).await;

        // Create producer from pool
        let producer = get_producer(&broker_string)
            .await
            .expect("Failed to create Kafka producer");

        // Publish message and get metadata
        let key = Some("test-key");
        let value = b"test message with metadata";

        let result = producer.publish_with_metadata(&topic, key, value).await;

        // Assert success
        assert!(result.is_ok(), "Publish with metadata should succeed");
        let delivery = result.unwrap();
        // Delivery contains partition and offset information (fields, not methods)
        assert!(delivery.partition >= 0, "Partition should be valid");
        assert!(delivery.offset >= 0, "Offset should be valid");
    }

    #[tokio::test]
    #[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
    async fn test_producer_publish_with_headers() {
        // Skip if integration tests not enabled
        if !should_run_integration_tests() {
            println!("Skipping integration test. Set INTEGRATION_TESTS=true to run.");
            return;
        }

        let brokers = get_test_kafka_brokers();
        let broker_string = brokers.join(",");

        // Create topic first using KafkaAdmin
        let topic = format!("test-producer-headers-{}", uuid::Uuid::now_v7());
        let admin = KafkaAdmin::new_with_cli_fallback(
            &broker_string,
            Some("usc-kafka-broker-1".to_string()),
        )
        .expect("Failed to create KafkaAdmin");
        let create_result = admin.create_topic(&topic, 1, 1).await;
        assert!(create_result.is_ok(), "Create topic should succeed");

        // Wait for topic to be ready (metadata propagation)
        // Increased wait time for KRaft mode
        sleep(Duration::from_millis(3000)).await;

        // Create producer from pool
        let producer = get_producer(&broker_string)
            .await
            .expect("Failed to create Kafka producer");

        // Wait for producer to be ready (metadata fetch)
        // Increased wait time for KRaft mode - producer needs time to discover topic metadata
        sleep(Duration::from_millis(3000)).await;

        // Publish message with headers
        let key = Some("test-key");
        let value = b"test message with headers";
        let headers = vec![
            ("header1", b"value1" as &[u8]),
            ("header2", b"value2" as &[u8]),
        ];

        let result = producer
            .publish_with_headers(&topic, key, value, headers)
            .await;

        // Assert success
        assert!(result.is_ok(), "Publish with headers should succeed");
    }

    #[tokio::test]
    #[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
    async fn test_producer_publish_with_headers_and_metadata() {
        // Skip if integration tests not enabled
        if !should_run_integration_tests() {
            println!("Skipping integration test. Set INTEGRATION_TESTS=true to run.");
            return;
        }

        let brokers = get_test_kafka_brokers();
        let broker_string = brokers.join(",");

        // Create topic first using KafkaAdmin
        let topic = format!("test-producer-headers-metadata-{}", uuid::Uuid::now_v7());
        let admin = KafkaAdmin::new_with_cli_fallback(
            &broker_string,
            Some("usc-kafka-broker-1".to_string()),
        )
        .expect("Failed to create KafkaAdmin");
        let create_result = admin.create_topic(&topic, 1, 1).await;
        assert!(create_result.is_ok(), "Create topic should succeed");

        // Wait for topic to be ready (metadata propagation)
        // Increased wait time for KRaft mode
        sleep(Duration::from_millis(3000)).await;

        // Create producer from pool
        let producer = get_producer(&broker_string)
            .await
            .expect("Failed to create Kafka producer");

        // Wait for producer to be ready (metadata fetch)
        // Increased wait time for KRaft mode - producer needs time to discover topic metadata
        sleep(Duration::from_millis(3000)).await;

        // Publish message with headers and get metadata
        let key = Some("test-key");
        let value = b"test message with headers and metadata";
        let headers = vec![
            ("correlation-id", b"test-123" as &[u8]),
            ("source-service", b"test-service" as &[u8]),
        ];

        let result = producer
            .publish_with_headers_and_metadata(&topic, key, value, headers)
            .await;

        // Assert success
        assert!(
            result.is_ok(),
            "Publish with headers and metadata should succeed"
        );
        let delivery = result.unwrap();
        assert!(delivery.partition >= 0, "Partition should be valid");
        assert!(delivery.offset >= 0, "Offset should be valid");
    }

    #[tokio::test]
    #[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
    async fn test_producer_batch_publish() {
        // Skip if integration tests not enabled
        if !should_run_integration_tests() {
            println!("Skipping integration test. Set INTEGRATION_TESTS=true to run.");
            return;
        }

        let brokers = get_test_kafka_brokers();
        let broker_string = brokers.join(",");

        // Create topic first using KafkaAdmin
        let topic = format!("test-producer-batch-{}", uuid::Uuid::now_v7());
        let admin = KafkaAdmin::new_with_cli_fallback(
            &broker_string,
            Some("usc-kafka-broker-1".to_string()),
        )
        .expect("Failed to create KafkaAdmin");
        let create_result = admin.create_topic(&topic, 1, 1).await;
        assert!(create_result.is_ok(), "Create topic should succeed");

        // Wait for topic to be ready (metadata propagation)
        // Increased wait time for KRaft mode
        sleep(Duration::from_millis(3000)).await;

        // Create producer from pool
        let producer = get_producer(&broker_string)
            .await
            .expect("Failed to create Kafka producer");

        // Wait for producer to be ready (metadata fetch)
        // Increased wait time for KRaft mode - producer needs time to discover topic metadata
        sleep(Duration::from_millis(3000)).await;

        // Publish batch of messages
        let messages = vec![
            (Some("key1"), b"value1" as &[u8]),
            (Some("key2"), b"value2" as &[u8]),
            (Some("key3"), b"value3" as &[u8]),
        ];

        for (key, value) in messages {
            let result = producer.publish(&topic, key, value).await;
            assert!(result.is_ok(), "Batch publish should succeed");
        }
    }

    #[tokio::test]
    #[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
    async fn test_producer_publish_without_key() {
        // Skip if integration tests not enabled
        if !should_run_integration_tests() {
            println!("Skipping integration test. Set INTEGRATION_TESTS=true to run.");
            return;
        }

        let brokers = get_test_kafka_brokers();
        let broker_string = brokers.join(",");

        // Create topic first using KafkaAdmin
        let topic = format!("test-producer-no-key-{}", uuid::Uuid::now_v7());
        let admin = KafkaAdmin::new_with_cli_fallback(
            &broker_string,
            Some("usc-kafka-broker-1".to_string()),
        )
        .expect("Failed to create KafkaAdmin");
        let create_result = admin.create_topic(&topic, 1, 1).await;
        assert!(create_result.is_ok(), "Create topic should succeed");

        // Wait for topic to be ready (metadata propagation)
        // Increased wait time for KRaft mode
        sleep(Duration::from_millis(3000)).await;

        // Create producer from pool
        let producer = get_producer(&broker_string)
            .await
            .expect("Failed to create Kafka producer");

        // Wait for producer to be ready (metadata fetch)
        // Increased wait time for KRaft mode - producer needs time to discover topic metadata
        sleep(Duration::from_millis(3000)).await;

        // Publish message without key
        let value = b"test message without key";

        let result = producer.publish(&topic, None, value).await;

        // Assert success
        assert!(result.is_ok(), "Publish without key should succeed");
    }
}
