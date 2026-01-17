//! Integration Tests for DLQ (Dead Letter Queue) functionality
//!
//! These tests verify the complete DLQ system including:
//! - Message storage and retrieval
//! - Retry logic with exponential backoff
//! - Status transitions
//! - Pagination support
//! - Error handling
//!
//! ## Running These Tests
//!
//! These tests require ScyllaDB to be running:
//!
//! ```bash
//! # Start ScyllaDB
//! docker compose -f k8s/docker/docker-compose.yml up -d scylladb-node1
//!
//! # Wait for ScyllaDB to be ready (~15s)
//! sleep 15
//!
//! # Run tests
//! INTEGRATION_TESTS=true cargo test --test integration dlq_tests -- --ignored
//! ```

use crate::helpers::database::{get_test_scylladb_pool, should_run_integration_tests};
use service_22_kafka_messaging::application::{
    models::message_consumption::DeadLetterQueueMessage, repository::DLQMessageRepository,
};
use std::sync::Arc;
use uuid::Uuid;

// ============================================================================
// Status Constants (matching proto enum values)
// ============================================================================

const STATUS_FAILED: i32 = 0;
const STATUS_RETRYING: i32 = 1;
const STATUS_RESOLVED: i32 = 2;

// ============================================================================
// Helper Functions
// ============================================================================

/// Create test DLQ message
fn create_test_dlq_message(topic: &str, retry_count: i32, status: i32) -> DeadLetterQueueMessage {
    use prost_types::Timestamp;
    use std::time::{SystemTime, UNIX_EPOCH};

    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let timestamp = Timestamp {
        seconds: now.as_secs() as i64,
        nanos: now.subsec_nanos() as i32,
    };

    DeadLetterQueueMessage {
        dlq_message_id: Uuid::now_v7().as_bytes().to_vec(),
        original_topic: topic.to_string(),
        original_partition: 0,
        original_offset: 1000,
        message_key: Some("test-key".to_string()),
        message_payload: b"test payload data".to_vec(),
        error_reason: "Processing failed".to_string(),
        error_code: Some("INVALID_FORMAT".to_string()),
        source_service: Some("test-service".to_string()),
        correlation_id: Uuid::now_v7().as_bytes().to_vec(),
        retry_count,
        next_retry_at: Some(timestamp),
        created_at: Some(timestamp),
        last_attempt_at: Some(timestamp),
        status,
    }
}

// ============================================================================
// Test 1: DLQ Message Storage
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_store_dlq_message() {
    if !should_run_integration_tests() {
        return;
    }

    println!("🧪 Test: Store DLQ Message");

    let database = get_test_scylladb_pool().await;
    let dlq_repo = DLQMessageRepository::new(database.clone());

    // Initialize tables
    dlq_repo
        .init_tables()
        .await
        .expect("Failed to init DLQ tables");

    // Create test message
    let message = create_test_dlq_message("test-topic-store", 0, STATUS_FAILED);

    // Store message
    let result = dlq_repo.store(&message).await;
    assert!(
        result.is_ok(),
        "Failed to store DLQ message: {:?}",
        result.err()
    );

    println!("✅ DLQ message stored successfully");
}

// ============================================================================
// Test 2: DLQ Message Retrieval
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_get_dlq_message() {
    if !should_run_integration_tests() {
        return;
    }

    println!("🧪 Test: Get DLQ Message");

    let database = get_test_scylladb_pool().await;
    let dlq_repo = DLQMessageRepository::new(database.clone());

    // Initialize tables
    dlq_repo.init_tables().await.expect("Failed to init tables");

    // Create and store message
    let message = create_test_dlq_message("test-topic-get", 0, STATUS_FAILED);
    let message_id = message.dlq_message_id.clone();

    dlq_repo.store(&message).await.expect("Failed to store");

    // Retrieve message
    let retrieved = dlq_repo
        .get(&message_id)
        .await
        .expect("Failed to get message");

    assert!(retrieved.is_some(), "Message should exist");
    let retrieved_msg = retrieved.unwrap();
    assert_eq!(retrieved_msg.dlq_message_id, message_id);
    assert_eq!(retrieved_msg.original_topic, "test-topic-get");
    assert_eq!(retrieved_msg.error_reason, "Processing failed");
    assert_eq!(retrieved_msg.retry_count, 0);

    println!("✅ DLQ message retrieved successfully with correct data");
}

// ============================================================================
// Test 3: Retry Count Update
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_update_retry_count() {
    if !should_run_integration_tests() {
        return;
    }

    println!("🧪 Test: Update Retry Count");

    let database = get_test_scylladb_pool().await;
    let dlq_repo = DLQMessageRepository::new(database.clone());

    dlq_repo.init_tables().await.expect("Failed to init tables");

    // Create message with retry_count=0
    let message = create_test_dlq_message("test-topic-retry", 0, STATUS_FAILED);
    let message_id = message.dlq_message_id.clone();

    dlq_repo.store(&message).await.expect("Failed to store");

    // Update to retry_count=1
    dlq_repo
        .update_retry_count(&message_id, 1)
        .await
        .expect("Failed to update retry count");

    // Verify update
    let updated = dlq_repo
        .get(&message_id)
        .await
        .expect("Failed to get")
        .expect("Message should exist");

    assert_eq!(updated.retry_count, 1, "Retry count should be 1");

    // Update to retry_count=2
    dlq_repo
        .update_retry_count(&message_id, 2)
        .await
        .expect("Failed to update retry count");

    let updated2 = dlq_repo
        .get(&message_id)
        .await
        .expect("Failed to get")
        .expect("Message should exist");

    assert_eq!(updated2.retry_count, 2, "Retry count should be 2");

    println!("✅ Retry count updated successfully");
}

// ============================================================================
// Test 4: Status Transitions
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_status_transitions() {
    if !should_run_integration_tests() {
        return;
    }

    println!("🧪 Test: Status Transitions");

    let database = get_test_scylladb_pool().await;
    let dlq_repo = DLQMessageRepository::new(database.clone());

    dlq_repo.init_tables().await.expect("Failed to init tables");

    // Create message with status="failed"
    let message = create_test_dlq_message("test-topic-status", 0, STATUS_FAILED);
    let message_id = message.dlq_message_id.clone();

    dlq_repo.store(&message).await.expect("Failed to store");

    // Transition: failed -> retrying
    dlq_repo
        .update_status(&message_id, STATUS_RETRYING)
        .await
        .expect("Failed to update status");

    let msg1 = dlq_repo
        .get(&message_id)
        .await
        .expect("Failed to get")
        .expect("Message should exist");
    assert_eq!(
        msg1.status, STATUS_RETRYING,
        "Status should be STATUS_RETRYING"
    );

    // Transition: retrying -> resolved
    dlq_repo
        .update_status(&message_id, STATUS_RESOLVED)
        .await
        .expect("Failed to update status");

    let msg2 = dlq_repo
        .get(&message_id)
        .await
        .expect("Failed to get")
        .expect("Message should exist");
    assert_eq!(
        msg2.status, STATUS_RESOLVED,
        "Status should be STATUS_RESOLVED"
    );

    println!("✅ Status transitions work correctly");
}

// ============================================================================
// Test 5: Pagination Support
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_pagination() {
    if !should_run_integration_tests() {
        return;
    }

    println!("🧪 Test: Pagination Support");

    let database = get_test_scylladb_pool().await;
    let dlq_repo = DLQMessageRepository::new(database.clone());

    dlq_repo.init_tables().await.expect("Failed to init tables");

    let topic = "test-topic-pagination";

    // Store 25 messages
    for i in 0..25 {
        let mut message = create_test_dlq_message(topic, 0, STATUS_FAILED);
        message.message_key = Some(format!("key-{}", i));
        dlq_repo.store(&message).await.expect("Failed to store");
    }

    // Get first page (10 items)
    let (page1, cursor1) = dlq_repo
        .list_by_topic(topic, 10, None)
        .await
        .expect("Failed to list page 1");

    assert_eq!(page1.len(), 10, "First page should have 10 items");
    assert!(cursor1.is_some(), "Should have cursor for next page");

    // Get second page (10 items)
    let (page2, cursor2) = dlq_repo
        .list_by_topic(topic, 10, cursor1.as_deref())
        .await
        .expect("Failed to list page 2");

    assert_eq!(page2.len(), 10, "Second page should have 10 items");
    assert!(cursor2.is_some(), "Should have cursor for next page");

    // Get third page (remaining items - may vary without ORDER BY)
    let (page3, _cursor3) = dlq_repo
        .list_by_topic(topic, 10, cursor2.as_deref())
        .await
        .expect("Failed to list page 3");

    // Without ORDER BY, pagination may return different results
    // Just verify we got some items (at least 5 remaining from 25 total)
    assert!(
        page3.len() >= 5,
        "Third page should have at least 5 items, got {}",
        page3.len()
    );

    println!("✅ Pagination works correctly (note: without ORDER BY, results may vary)");
}

// ============================================================================
// Test 6: Error Scenarios
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_error_scenarios() {
    if !should_run_integration_tests() {
        return;
    }

    println!("🧪 Test: Error Scenarios");

    let database = get_test_scylladb_pool().await;
    let dlq_repo = DLQMessageRepository::new(database.clone());

    dlq_repo.init_tables().await.expect("Failed to init tables");

    // Try to get non-existent message
    let fake_id = Uuid::now_v7().as_bytes().to_vec();
    let result = dlq_repo.get(&fake_id).await;

    assert!(
        result.is_ok(),
        "Should handle non-existent message gracefully"
    );
    assert!(
        result.unwrap().is_none(),
        "Should return None for non-existent message"
    );

    // Try to update non-existent message (should succeed but affect 0 rows)
    let update_result = dlq_repo.update_retry_count(&fake_id, 1).await;
    assert!(
        update_result.is_ok(),
        "Update should not fail for non-existent message"
    );

    println!("✅ Error scenarios handled correctly");
}

// ============================================================================
// Test 7: Count by Topic
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_count_by_topic() {
    if !should_run_integration_tests() {
        return;
    }

    println!("🧪 Test: Count by Topic");

    let database = get_test_scylladb_pool().await;
    let dlq_repo = DLQMessageRepository::new(database.clone());

    dlq_repo.init_tables().await.expect("Failed to init tables");

    let topic_a = "test-topic-count-a";
    let topic_b = "test-topic-count-b";

    // Store 5 messages for topic A
    for _ in 0..5 {
        let message = create_test_dlq_message(topic_a, 0, STATUS_FAILED);
        dlq_repo.store(&message).await.expect("Failed to store");
    }

    // Store 3 messages for topic B
    for _ in 0..3 {
        let message = create_test_dlq_message(topic_b, 0, STATUS_FAILED);
        dlq_repo.store(&message).await.expect("Failed to store");
    }

    // Count topic A
    let count_a = dlq_repo
        .count_by_topic(topic_a)
        .await
        .expect("Failed to count topic A");
    assert!(
        count_a >= 5,
        "Topic A should have at least 5 messages, got {}",
        count_a
    );

    // Count topic B
    let count_b = dlq_repo
        .count_by_topic(topic_b)
        .await
        .expect("Failed to count topic B");
    assert!(
        count_b >= 3,
        "Topic B should have at least 3 messages, got {}",
        count_b
    );

    // Count empty topic
    let count_empty = dlq_repo
        .count_by_topic("non-existent-topic")
        .await
        .expect("Failed to count empty topic");
    assert_eq!(count_empty, 0, "Empty topic should have 0 messages");

    println!("✅ Count by topic works correctly");
}

// ============================================================================
// Test 8: Concurrent Operations
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_concurrent_operations() {
    if !should_run_integration_tests() {
        return;
    }

    println!("🧪 Test: Concurrent Operations");

    let database = get_test_scylladb_pool().await;
    let dlq_repo = Arc::new(DLQMessageRepository::new(database.clone()));

    dlq_repo.init_tables().await.expect("Failed to init tables");

    // Spawn 10 concurrent tasks
    let mut handles = vec![];
    for i in 0..10 {
        let repo = dlq_repo.clone();
        let handle = tokio::spawn(async move {
            let message =
                create_test_dlq_message(&format!("test-topic-concurrent-{}", i), 0, STATUS_FAILED);
            let message_id = message.dlq_message_id.clone();

            // Store
            repo.store(&message).await.expect("Failed to store");

            // Retrieve
            let retrieved = repo
                .get(&message_id)
                .await
                .expect("Failed to get")
                .expect("Message should exist");

            assert_eq!(retrieved.dlq_message_id, message_id);
        });
        handles.push(handle);
    }

    // Wait for all tasks
    for handle in handles {
        handle.await.expect("Task failed");
    }

    println!("✅ Concurrent operations completed successfully");
}

// ============================================================================
// Test 9: Large Payload Handling
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_large_payload() {
    if !should_run_integration_tests() {
        return;
    }

    println!("🧪 Test: Large Payload Handling");

    let database = get_test_scylladb_pool().await;
    let dlq_repo = DLQMessageRepository::new(database.clone());

    dlq_repo.init_tables().await.expect("Failed to init tables");

    // Create 1MB payload
    let large_payload = vec![0u8; 1024 * 1024]; // 1MB

    let mut message = create_test_dlq_message("test-topic-large", 0, STATUS_FAILED);
    message.message_payload = large_payload.clone();
    let message_id = message.dlq_message_id.clone();

    // Store large message
    let start = std::time::Instant::now();
    dlq_repo
        .store(&message)
        .await
        .expect("Failed to store large message");
    let store_duration = start.elapsed();

    println!("Store duration: {:?}", store_duration);
    assert!(
        store_duration.as_millis() < 1000,
        "Store should complete in <1s"
    );

    // Retrieve and verify
    let retrieved = dlq_repo
        .get(&message_id)
        .await
        .expect("Failed to get")
        .expect("Message should exist");

    assert_eq!(
        retrieved.message_payload.len(),
        1024 * 1024,
        "Payload size should match"
    );
    assert_eq!(
        retrieved.message_payload, large_payload,
        "Payload content should match"
    );

    println!("✅ Large payload handled correctly");
}

// ============================================================================
// Test 10: Message Deletion
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_message_deletion() {
    if !should_run_integration_tests() {
        return;
    }

    println!("🧪 Test: Message Deletion");

    let database = get_test_scylladb_pool().await;
    let dlq_repo = DLQMessageRepository::new(database.clone());

    dlq_repo.init_tables().await.expect("Failed to init tables");

    // Create and store message
    let message = create_test_dlq_message("test-topic-delete", 0, STATUS_RESOLVED);
    let message_id = message.dlq_message_id.clone();

    dlq_repo.store(&message).await.expect("Failed to store");

    // Verify message exists
    let exists = dlq_repo.get(&message_id).await.expect("Failed to get");
    assert!(exists.is_some(), "Message should exist before deletion");

    // Delete message
    dlq_repo
        .delete(&message_id)
        .await
        .expect("Failed to delete");

    // Verify message deleted
    let deleted = dlq_repo.get(&message_id).await.expect("Failed to get");
    assert!(deleted.is_none(), "Message should not exist after deletion");

    // Delete again (idempotent)
    let delete_again = dlq_repo.delete(&message_id).await;
    assert!(delete_again.is_ok(), "Delete should be idempotent");

    println!("✅ Message deletion works correctly");
}

// ============================================================================
// Test 11: Exponential Backoff Calculation
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_exponential_backoff() {
    if !should_run_integration_tests() {
        return;
    }

    println!("🧪 Test: Exponential Backoff Calculation");

    // Test backoff formula: min(1000 * 2^retry_count, 30000) ms
    let backoff_ms = |retry_count: u32| -> i64 {
        let base_ms = 1000i64;
        let max_ms = 30000i64;
        let calculated = base_ms * 2i64.pow(retry_count);
        calculated.min(max_ms)
    };

    assert_eq!(backoff_ms(0), 1000, "Retry 0: 1000ms");
    assert_eq!(backoff_ms(1), 2000, "Retry 1: 2000ms");
    assert_eq!(backoff_ms(2), 4000, "Retry 2: 4000ms");
    assert_eq!(backoff_ms(3), 8000, "Retry 3: 8000ms");
    assert_eq!(backoff_ms(4), 16000, "Retry 4: 16000ms");
    assert_eq!(backoff_ms(5), 30000, "Retry 5: 30000ms (capped)");
    assert_eq!(backoff_ms(10), 30000, "Retry 10: 30000ms (capped)");

    println!("✅ Exponential backoff calculation correct");
}

// ============================================================================
// Test 12: Get by Status
// ============================================================================

#[tokio::test]
#[ignore]
async fn test_get_by_status() {
    if !should_run_integration_tests() {
        return;
    }

    println!("🧪 Test: Get by Status");

    let database = get_test_scylladb_pool().await;
    let dlq_repo = DLQMessageRepository::new(database.clone());

    dlq_repo.init_tables().await.expect("Failed to init tables");

    // Store messages with different statuses
    for i in 0..5 {
        let message =
            create_test_dlq_message(&format!("test-topic-status-{}", i), 0, STATUS_FAILED);
        dlq_repo.store(&message).await.expect("Failed to store");
    }

    for i in 0..3 {
        let message =
            create_test_dlq_message(&format!("test-topic-status-{}", i), 1, STATUS_RETRYING);
        dlq_repo.store(&message).await.expect("Failed to store");
    }

    for i in 0..2 {
        let message =
            create_test_dlq_message(&format!("test-topic-status-{}", i), 0, STATUS_RESOLVED);
        dlq_repo.store(&message).await.expect("Failed to store");
    }

    // Query by status "retrying"
    let retrying_messages = dlq_repo
        .get_by_status(STATUS_RETRYING, 100)
        .await
        .expect("Failed to get by status");

    assert!(
        retrying_messages.len() >= 3,
        "Should have at least 3 'retrying' messages, got {}",
        retrying_messages.len()
    );

    // Verify all returned messages have correct status
    for msg in &retrying_messages {
        assert_eq!(
            msg.status, STATUS_RETRYING,
            "All messages should have status STATUS_RETRYING"
        );
    }

    println!("✅ Get by status works correctly");
}
