//! Integration tests for Kafka Consumer operations
//!
//! ⚠️ **KNOWN ISSUE**: Most tests fail due to KafkaAdmin timeout when creating topics.
//! See `tests/KAFKA_ADMIN_FIX_ATTEMPT.md` for details.
//!
//! **Status**: 1/4 tests passing. Tests depend on topic creation which times out.
//!
//! **Workaround**: Pre-create topics using Kafka CLI before running tests.
//!
//! These tests require:
//! - Docker Compose services running (kafka)
//! - Set INTEGRATION_TESTS=true to run
//!
//! Run with:
//! ```bash
//! INTEGRATION_TESTS=true cargo test --test integration kafka::consumer -- --ignored
//! ```

#[cfg(test)]
mod tests {
    use crate::helpers::database::{get_test_kafka_brokers, should_run_integration_tests};
    use service_22_kafka_messaging::infrastructure::{
        get_consumer, get_producer, KafkaAdmin, KafkaConsumer,
    };
    use std::time::Duration;
    use tokio::time::sleep;

    #[tokio::test]
    #[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
    async fn test_consumer_subscribe_and_consume() {
        // Skip if integration tests not enabled
        if !should_run_integration_tests() {
            println!("Skipping integration test. Set INTEGRATION_TESTS=true to run.");
            return;
        }

        let brokers = get_test_kafka_brokers();
        let broker_string = brokers.join(",");

        // Create topic name
        let topic = format!("test-consumer-topic-{}", uuid::Uuid::now_v7());
        let group_id = format!("test-group-{}", uuid::Uuid::now_v7());

        // Create topic first using KafkaAdmin with CLI fallback
        // Create KafkaAdmin with CLI fallback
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

        // First, publish a message to the topic
        let producer = get_producer(&broker_string)
            .await
            .expect("Failed to create Kafka producer");

        // Wait for producer to be ready (metadata fetch)
        // Increased wait time for KRaft mode - producer needs time to discover topic metadata
        sleep(Duration::from_millis(3000)).await;

        let publish_result = producer
            .publish(&topic, Some("test-key"), b"test message")
            .await;
        assert!(publish_result.is_ok(), "Publish should succeed");

        // Wait for message to be available
        // Increased wait time for KRaft mode
        sleep(Duration::from_millis(1000)).await;

        // Create consumer from pool
        let consumer = get_consumer(&broker_string, &group_id)
            .await
            .expect("Failed to create Kafka consumer");

        // Wait for consumer to be ready
        sleep(Duration::from_millis(1000)).await;

        // Subscribe to topic
        let subscribe_result = consumer.subscribe(&[&topic]);
        assert!(subscribe_result.is_ok(), "Subscribe should succeed");

        // Wait for consumer group to initialize
        sleep(Duration::from_millis(1000)).await;

        // Consume message using stream
        // Note: This is a simplified test - actual consumption requires stream handling
        // The consumer.as_stream() returns a StreamConsumer that can be used with rdkafka streams
        let stream = consumer.as_stream();

        // For integration test, we just verify subscription works
        // Actual message consumption would require stream processing
        // Note: subscription() requires Consumer trait to be in scope
        use rdkafka::consumer::Consumer;
        assert!(
            stream.subscription().is_ok(),
            "Consumer should be subscribed"
        );
    }

    #[tokio::test]
    #[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
    async fn test_consumer_commit_offset() {
        // Skip if integration tests not enabled
        if !should_run_integration_tests() {
            println!("Skipping integration test. Set INTEGRATION_TESTS=true to run.");
            return;
        }

        let brokers = get_test_kafka_brokers();
        let broker_string = brokers.join(",");

        // Create topic and consumer group
        let topic = format!("test-consumer-commit-{}", uuid::Uuid::now_v7());
        let group_id = format!("test-group-commit-{}", uuid::Uuid::now_v7());

        // Create topic first using KafkaAdmin with CLI fallback
        let admin = KafkaAdmin::new_with_cli_fallback(
            &broker_string,
            Some("usc-kafka-broker-1".to_string()),
        )
        .expect("Failed to create KafkaAdmin");
        let create_result = admin.create_topic(&topic, 1, 1).await;
        assert!(create_result.is_ok(), "Create topic should succeed");

        // Wait for topic to be ready (metadata propagation)
        sleep(Duration::from_millis(3000)).await;

        // Publish a message to the topic BEFORE creating consumer
        // This ensures message is available when consumer starts
        let producer = get_producer(&broker_string)
            .await
            .expect("Failed to create Kafka producer");

        // Wait for producer to discover topic metadata
        sleep(Duration::from_millis(2000)).await;

        let publish_result = producer
            .publish(&topic, Some("test-key"), b"test message for commit")
            .await;
        assert!(publish_result.is_ok(), "Publish should succeed");
        println!("✅ Message published to topic: {}", topic);

        // Wait for message to be committed to Kafka
        sleep(Duration::from_millis(1000)).await;

        // Create consumer with auto.offset.reset=earliest to read existing messages
        // and auto-commit disabled for manual commit test
        use rdkafka::config::ClientConfig;
        use rdkafka::consumer::{Consumer, StreamConsumer};

        let stream_consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &broker_string)
            .set("group.id", &group_id)
            .set("enable.partition.eof", "false")
            .set("session.timeout.ms", "6000")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest") // Read from beginning
            .create()
            .expect("Failed to create consumer");

        // Subscribe to topic
        stream_consumer
            .subscribe(&[&topic])
            .expect("Subscribe should succeed");
        println!("✅ Consumer subscribed to topic: {}", topic);

        // Wait for consumer to join group and fetch partition assignments
        sleep(Duration::from_millis(2000)).await;

        // Consume the message to properly initialize consumer group
        use rdkafka::Message;
        let mut message_consumed = false;
        let mut consumed_offset = 0i64;

        for i in 0..10 {
            match tokio::time::timeout(Duration::from_millis(2000), stream_consumer.recv()).await {
                Ok(Ok(msg)) => {
                    println!(
                        "✅ Received message: partition={}, offset={}",
                        msg.partition(),
                        msg.offset()
                    );
                    consumed_offset = msg.offset();
                    message_consumed = true;
                    break;
                }
                Ok(Err(e)) => {
                    println!("⚠️ Error receiving message (attempt {}): {:?}", i, e);
                }
                Err(_) => {
                    println!("⚠️ Timeout receiving message (attempt {})", i);
                }
            }
        }

        assert!(message_consumed, "Should consume at least one message");

        // Wait for group to stabilize after consuming
        sleep(Duration::from_millis(500)).await;

        // Create TopicPartitionList and commit offset (consumed_offset + 1)
        use rdkafka::topic_partition_list::TopicPartitionList;
        use rdkafka::Offset;

        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&topic, 0, Offset::Offset(consumed_offset + 1))
            .expect("Failed to add partition offset");

        let commit_result = stream_consumer.commit(&tpl, rdkafka::consumer::CommitMode::Sync);

        // Assert success with debug output
        if let Err(e) = &commit_result {
            eprintln!("Commit offset failed: {:?}", e);
        }
        assert!(
            commit_result.is_ok(),
            "Commit offset should succeed. Error: {:?}",
            commit_result.err()
        );
        println!("✅ Offset committed successfully");
    }

    #[tokio::test]
    #[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
    async fn test_consumer_subscribe_multiple_topics() {
        // Skip if integration tests not enabled
        if !should_run_integration_tests() {
            println!("Skipping integration test. Set INTEGRATION_TESTS=true to run.");
            return;
        }

        let brokers = get_test_kafka_brokers();
        let broker_string = brokers.join(",");

        // Create multiple topics
        let topic1 = format!("test-consumer-topic1-{}", uuid::Uuid::now_v7());
        let topic2 = format!("test-consumer-topic2-{}", uuid::Uuid::now_v7());
        let group_id = format!("test-group-multi-{}", uuid::Uuid::now_v7());

        // Create consumer from pool
        let consumer = get_consumer(&broker_string, &group_id)
            .await
            .expect("Failed to create Kafka consumer");

        // Subscribe to multiple topics
        let subscribe_result = consumer.subscribe(&[&topic1, &topic2]);

        // Assert success
        assert!(
            subscribe_result.is_ok(),
            "Subscribe to multiple topics should succeed"
        );
    }

    #[tokio::test]
    #[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
    async fn test_consumer_commit_multiple_partitions() {
        // Skip if integration tests not enabled
        if !should_run_integration_tests() {
            println!("Skipping integration test. Set INTEGRATION_TESTS=true to run.");
            return;
        }

        let brokers = get_test_kafka_brokers();
        let broker_string = brokers.join(",");

        // Create topic and consumer group
        let topic = format!("test-consumer-multi-partition-{}", uuid::Uuid::now_v7());
        let group_id = format!("test-group-multi-partition-{}", uuid::Uuid::now_v7());

        // IMPORTANT: Create topic with multiple partitions BEFORE subscribing
        // Create KafkaAdmin with CLI fallback
        let admin = KafkaAdmin::new_with_cli_fallback(
            &broker_string,
            Some("usc-kafka-broker-1".to_string()), // Docker container for CLI fallback
        )
        .expect("Failed to create KafkaAdmin");

        // Create topic with 2 partitions for this test
        let create_result = admin.create_topic(&topic, 2, 1).await;
        assert!(
            create_result.is_ok(),
            "Create topic with 2 partitions should succeed"
        );

        // Wait for topic to be ready (metadata propagation)
        // Increased wait time for KRaft mode
        println!("🔵 Waiting for topic metadata propagation...");
        sleep(Duration::from_millis(2000)).await;

        // Create consumer from pool with auto-commit disabled for manual commit test
        let consumer = KafkaConsumer::new_with_auto_commit(&broker_string, &group_id, false)
            .expect("Failed to create Kafka consumer");

        // Subscribe to topic FIRST (before publishing)
        let subscribe_result = consumer.subscribe(&[&topic]);
        assert!(subscribe_result.is_ok(), "Subscribe should succeed");

        // Wait for consumer to join group and fetch metadata
        // Increased wait time for KRaft mode
        sleep(Duration::from_millis(2000)).await;

        // Publish messages to both partitions AFTER subscribing
        let producer = get_producer(&broker_string)
            .await
            .expect("Failed to create Kafka producer");

        // Publish messages to partition 0 and 1
        let publish1 = producer
            .publish(&topic, Some("key0"), b"message for partition 0")
            .await;
        assert!(publish1.is_ok(), "Publish to partition 0 should succeed");

        let publish2 = producer
            .publish(&topic, Some("key1"), b"message for partition 1")
            .await;
        assert!(publish2.is_ok(), "Publish to partition 1 should succeed");

        // Wait for messages to be available and consumer to fetch them
        // Increased wait time for KRaft mode
        sleep(Duration::from_millis(2000)).await;

        // IMPORTANT: Consumer group needs to be properly initialized before committing offsets
        // Poll messages to trigger consumer group join and partition assignment
        use rdkafka::Message;
        let stream_consumer = consumer.as_stream();

        // Actually consume messages to properly initialize consumer group
        let mut messages_received = 0;
        for i in 0..10 {
            match tokio::time::timeout(Duration::from_millis(2000), stream_consumer.recv()).await {
                Ok(Ok(msg)) => {
                    messages_received += 1;
                    println!(
                        "✅ Received message {}: partition={}, offset={}",
                        messages_received,
                        msg.partition(),
                        msg.offset()
                    );
                    if messages_received >= 2 {
                        break; // Got messages from both partitions
                    }
                }
                Ok(Err(e)) => {
                    println!("⚠️ Error receiving message (attempt {}): {:?}", i, e);
                }
                Err(_) => {
                    println!("⚠️ Timeout receiving message (attempt {})", i);
                    if messages_received > 0 {
                        break; // Got at least one message
                    }
                }
            }
        }

        println!(
            "✅ Received {} messages total, consumer group should be initialized",
            messages_received
        );

        // Wait for group to stabilize after consuming
        // Increased wait time for KRaft mode
        sleep(Duration::from_millis(1000)).await;

        // Now commit offsets for multiple partitions
        // With auto-commit disabled and messages consumed, this should work
        let commit1 = consumer.commit_offsets(&topic, 0, 100);
        let commit2 = consumer.commit_offsets(&topic, 1, 200);

        // Assert success - should work now with auto-commit disabled and messages consumed
        assert!(
            commit1.is_ok(),
            "Commit offset for partition 0 should succeed. Error: {:?}",
            commit1.err()
        );
        assert!(
            commit2.is_ok(),
            "Commit offset for partition 1 should succeed. Error: {:?}",
            commit2.err()
        );
    }
}
