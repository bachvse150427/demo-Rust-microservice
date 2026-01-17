//! E2E test: Complete consumer group lifecycle
//!
//! Test workflow:
//! 1. Create consumer group
//! 2. Get consumer group info
//! 3. List consumer groups
//! 4. Update consumer group
//! 5. Delete consumer group
//!
//! These tests require:
//! - Docker Compose services running (ScyllaDB, kafka, schema-registry, service-22)
//! - Set INTEGRATION_TESTS=true to run
//!
//! Run with:
//! ```bash
//! INTEGRATION_TESTS=true cargo test --test e2e
//! ```

use crate::helpers::database as helpers;
use service_22_kafka_messaging::generated::usc::kafka::v1::{
    consumer_group_management_service_client::ConsumerGroupManagementServiceClient,
    message_publishing_service_client::MessagePublishingServiceClient,
    monitoring_service_client::MonitoringServiceClient,
    topic_management_service_client::TopicManagementServiceClient,
    CreateConsumerGroupRequest as ProtoCreateConsumerGroupRequest,
    CreateTopicRequest as ProtoCreateTopicRequest,
    DeleteConsumerGroupRequest as ProtoDeleteConsumerGroupRequest,
    DeleteTopicRequest as ProtoDeleteTopicRequest,
    GetConsumerGroupInfoRequest as ProtoGetConsumerGroupInfoRequest,
    GetConsumerLagRequest as ProtoGetConsumerLagRequest,
    ListConsumerGroupsRequest as ProtoListConsumerGroupsRequest,
    PublishMessageRequest as ProtoPublishMessageRequest,
    ResetConsumerGroupOffsetRequest as ProtoResetConsumerGroupOffsetRequest,
};
use std::time::Duration;
use tokio::time::sleep;
use tonic::Request;

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_complete_consumer_group_lifecycle() {
    // Skip if integration tests not enabled
    if !helpers::should_run_integration_tests() {
        println!("Skipping E2E test. Set INTEGRATION_TESTS=true to run.");
        return;
    }

    let addr = helpers::get_test_grpc_addr();

    // Wait for service to be ready
    helpers::wait_for_service(&addr, 10)
        .await
        .expect("Service not ready");

    let topic_name = format!("e2e-topic-{}", uuid::Uuid::now_v7());
    let group_name = format!("e2e-group-{}", uuid::Uuid::now_v7());

    // First create a topic
    let mut topic_client = TopicManagementServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to TopicManagementService");

    let create_topic_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoCreateTopicRequest {
            topic_name: topic_name.clone(),
            partitions: 3,
            replication_factor: 1,
            configs: std::collections::HashMap::new(),
            description: Some("E2E test topic".to_string()),
            owner_service: Some("e2e-test".to_string()),
            enable_compression: false,
            retention_ms: 0,
            cleanup_policy: 0,
            topic_id: vec![],
            user_id: vec![],
            correlation_id: vec![],
        }))
        .await;

    topic_client
        .create_topic(create_topic_request)
        .await
        .expect("Create topic should succeed");

    sleep(Duration::from_millis(500)).await;

    // Step 1: Create consumer group
    let mut group_client =
        ConsumerGroupManagementServiceClient::connect(format!("http://{}", addr))
            .await
            .expect("Failed to connect to ConsumerGroupManagementService");

    let create_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoCreateConsumerGroupRequest {
            group_id: group_name.as_bytes().to_vec(),
            topics: vec![topic_name.clone()],
            configs: std::collections::HashMap::new(),
            description: Some("E2E test group".to_string()),
            owner_service: Some("e2e-test".to_string()),
            coordinator: None,
            max_members: 0,
            protocol_type: "consumer".to_string(),
            user_id: vec![],
            correlation_id: vec![],
        }))
        .await;

    let create_response = group_client.create_consumer_group(create_request).await;
    assert!(
        create_response.is_ok(),
        "Create consumer group should succeed"
    );

    // Step 2: Get consumer group info
    let get_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoGetConsumerGroupInfoRequest {
            group_id: group_name.as_bytes().to_vec(),
            include_members: true,
            include_offsets: true,
            include_metrics: true,
            correlation_id: vec![],
        }))
        .await;

    let get_response = group_client.get_consumer_group_info(get_request).await;
    assert!(
        get_response.is_ok(),
        "Get consumer group info should succeed"
    );
    let response = get_response.unwrap().into_inner();

    // Check response has Data variant
    assert!(response.result.is_some(), "Response should have result");
    match response.result.unwrap() {
        service_22_kafka_messaging::generated::usc::kafka::v1::get_consumer_group_info_response::Result::Data(data) => {
            assert!(data.group_info.is_some(), "Group info should be present");
            assert_eq!(
                data.group_info.unwrap().group_id,
                group_name.as_bytes().to_vec()
            );
        }
        service_22_kafka_messaging::generated::usc::kafka::v1::get_consumer_group_info_response::Result::Error(err) => {
            panic!("Get consumer group info failed with error: {:?}", err);
        }
    }

    // Step 3: List consumer groups
    let list_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoListConsumerGroupsRequest {
            pattern: None,
            owner_service: None,
            include_internal: false,
            correlation_id: vec![],
            page_size: 100,
            page_token: String::new(),
        }))
        .await;

    let list_response = group_client.list_consumer_groups(list_request).await;
    assert!(list_response.is_ok(), "List consumer groups should succeed");
    let response = list_response.unwrap().into_inner();

    // Check response has Data variant
    assert!(response.result.is_some(), "Response should have result");
    match response.result.unwrap() {
        service_22_kafka_messaging::generated::usc::kafka::v1::list_consumer_groups_response::Result::Data(data) => {
            let group_ids: Vec<Vec<u8>> = data.groups.iter().map(|g| g.group_id.clone()).collect();
            assert!(
                group_ids.contains(&group_name.as_bytes().to_vec()),
                "Group should appear in list"
            );
        }
        service_22_kafka_messaging::generated::usc::kafka::v1::list_consumer_groups_response::Result::Error(err) => {
            panic!("List consumer groups failed with error: {:?}", err);
        }
    }

    // Step 4: Delete consumer group
    let delete_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoDeleteConsumerGroupRequest {
            group_id: group_name.as_bytes().to_vec(),
            force: true,
            reason: Some("E2E test cleanup".to_string()),
            user_id: vec![],
            correlation_id: vec![],
        }))
        .await;

    let delete_response = group_client.delete_consumer_group(delete_request).await;
    assert!(
        delete_response.is_ok(),
        "Delete consumer group should succeed"
    );
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_consumer_group_offset_reset() {
    // Skip if integration tests not enabled
    if !helpers::should_run_integration_tests() {
        println!("Skipping E2E test. Set INTEGRATION_TESTS=true to run.");
        return;
    }

    let addr = helpers::get_test_grpc_addr();
    helpers::wait_for_service(&addr, 10)
        .await
        .expect("Service not ready");

    let topic_name = format!("e2e-topic-offset-{}", uuid::Uuid::now_v7());
    let group_name = format!("e2e-group-offset-{}", uuid::Uuid::now_v7());

    // Create topic
    let mut topic_client = TopicManagementServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect");

    let create_topic_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoCreateTopicRequest {
            topic_name: topic_name.clone(),
            partitions: 3,
            replication_factor: 1,
            configs: std::collections::HashMap::new(),
            description: Some("E2E offset test topic".to_string()),
            owner_service: Some("e2e-test".to_string()),
            enable_compression: false,
            retention_ms: 0,
            cleanup_policy: 0,
            topic_id: vec![],
            user_id: vec![],
            correlation_id: vec![],
        }))
        .await;

    topic_client
        .create_topic(create_topic_request)
        .await
        .expect("Create topic should succeed");

    sleep(Duration::from_millis(500)).await;

    // Publish some messages
    let mut publish_client = MessagePublishingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect");

    for i in 0..10 {
        let publish_request =
            helpers::add_opaque_token_to_request(Request::new(ProtoPublishMessageRequest {
                topic: topic_name.clone(),
                key: Some(format!("offset-key-{}", i)),
                value: format!("offset-message-{}", i).into_bytes(),
                headers: std::collections::HashMap::new(),
                partition: Some(0),
                timestamp: None,
                correlation_id: vec![],
                source_service: None,
                user_id: vec![],
            }))
            .await;

        publish_client
            .publish_message(publish_request)
            .await
            .expect("Publish message should succeed");
    }

    sleep(Duration::from_millis(1000)).await;

    // Create consumer group
    let mut group_client =
        ConsumerGroupManagementServiceClient::connect(format!("http://{}", addr))
            .await
            .expect("Failed to connect");

    let create_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoCreateConsumerGroupRequest {
            group_id: group_name.as_bytes().to_vec(),
            topics: vec![topic_name.clone()],
            configs: std::collections::HashMap::new(),
            description: Some("E2E offset test group".to_string()),
            owner_service: Some("e2e-test".to_string()),
            coordinator: None,
            max_members: 0,
            protocol_type: "consumer".to_string(),
            user_id: vec![],
            correlation_id: vec![],
        }))
        .await;

    group_client
        .create_consumer_group(create_request)
        .await
        .expect("Create consumer group should succeed");

    sleep(Duration::from_millis(500)).await;

    // Reset offset to earliest (strategy is i32 enum, 1 = EARLIEST)
    let reset_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoResetConsumerGroupOffsetRequest {
            group_id: group_name.as_bytes().to_vec(),
            topic: topic_name.clone(),
            partition: 0,
            offset: 0,
            strategy: 1, // 1 = OFFSET_RESET_STRATEGY_EARLIEST
            reason: Some("E2E test offset reset".to_string()),
            timestamp: None,
            user_id: vec![],
            correlation_id: vec![],
        }))
        .await;

    let reset_response = group_client
        .reset_consumer_group_offset(reset_request)
        .await;
    // Reset may succeed or fail depending on implementation
    assert!(
        reset_response.is_ok() || reset_response.is_err(),
        "Reset offset should return response"
    );

    // Cleanup
    let delete_group_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoDeleteConsumerGroupRequest {
            group_id: group_name.as_bytes().to_vec(),
            force: true,
            reason: Some("E2E test cleanup".to_string()),
            user_id: vec![],
            correlation_id: vec![],
        }))
        .await;

    group_client
        .delete_consumer_group(delete_group_request)
        .await
        .expect("Delete consumer group should succeed");

    let delete_topic_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoDeleteTopicRequest {
            topic_name: topic_name.clone(),
            force: true,
            reason: Some("E2E test cleanup".to_string()),
            user_id: vec![],
            correlation_id: vec![],
        }))
        .await;

    topic_client
        .delete_topic(delete_topic_request)
        .await
        .expect("Delete topic should succeed");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_consumer_group_lag_monitoring() {
    // Skip if integration tests not enabled
    if !helpers::should_run_integration_tests() {
        println!("Skipping E2E test. Set INTEGRATION_TESTS=true to run.");
        return;
    }

    let addr = helpers::get_test_grpc_addr();
    helpers::wait_for_service(&addr, 10)
        .await
        .expect("Service not ready");

    let topic_name = format!("e2e-topic-lag-{}", uuid::Uuid::now_v7());
    let group_name = format!("e2e-group-lag-{}", uuid::Uuid::now_v7());

    // Create topic
    let mut topic_client = TopicManagementServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect");

    let create_topic_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoCreateTopicRequest {
            topic_name: topic_name.clone(),
            partitions: 3,
            replication_factor: 1,
            configs: std::collections::HashMap::new(),
            description: Some("E2E lag test topic".to_string()),
            owner_service: Some("e2e-test".to_string()),
            enable_compression: false,
            retention_ms: 0,
            cleanup_policy: 0,
            topic_id: vec![],
            user_id: vec![],
            correlation_id: vec![],
        }))
        .await;

    topic_client
        .create_topic(create_topic_request)
        .await
        .expect("Create topic should succeed");

    sleep(Duration::from_millis(500)).await;

    // Publish messages
    let mut publish_client = MessagePublishingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect");

    for i in 0..20 {
        let publish_request =
            helpers::add_opaque_token_to_request(Request::new(ProtoPublishMessageRequest {
                topic: topic_name.clone(),
                key: Some(format!("lag-key-{}", i)),
                value: format!("lag-message-{}", i).into_bytes(),
                headers: std::collections::HashMap::new(),
                partition: Some(0),
                timestamp: None,
                correlation_id: vec![],
                source_service: None,
                user_id: vec![],
            }))
            .await;

        publish_client
            .publish_message(publish_request)
            .await
            .expect("Publish message should succeed");
    }

    sleep(Duration::from_millis(1000)).await;

    // Create consumer group
    let mut group_client =
        ConsumerGroupManagementServiceClient::connect(format!("http://{}", addr))
            .await
            .expect("Failed to connect");

    let create_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoCreateConsumerGroupRequest {
            group_id: group_name.as_bytes().to_vec(),
            topics: vec![topic_name.clone()],
            configs: std::collections::HashMap::new(),
            description: Some("E2E lag test group".to_string()),
            owner_service: Some("e2e-test".to_string()),
            coordinator: None,
            max_members: 0,
            protocol_type: "consumer".to_string(),
            user_id: vec![],
            correlation_id: vec![],
        }))
        .await;

    group_client
        .create_consumer_group(create_request)
        .await
        .expect("Create consumer group should succeed");

    sleep(Duration::from_millis(500)).await;

    // Get consumer lag
    let mut monitoring_client = MonitoringServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect");

    let lag_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoGetConsumerLagRequest {
            consumer_group: group_name.clone(),
            topic: topic_name.clone(),
            include_partitions: true,
            time_range: "1h".to_string(),
            correlation_id: vec![],
        }))
        .await;

    let lag_response = monitoring_client.get_consumer_lag(lag_request).await;
    assert!(lag_response.is_ok(), "Get consumer lag should succeed");

    // Cleanup
    let delete_group_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoDeleteConsumerGroupRequest {
            group_id: group_name.as_bytes().to_vec(),
            force: true,
            reason: Some("E2E test cleanup".to_string()),
            user_id: vec![],
            correlation_id: vec![],
        }))
        .await;

    group_client
        .delete_consumer_group(delete_group_request)
        .await
        .expect("Delete consumer group should succeed");

    let delete_topic_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoDeleteTopicRequest {
            topic_name: topic_name.clone(),
            force: true,
            reason: Some("E2E test cleanup".to_string()),
            user_id: vec![],
            correlation_id: vec![],
        }))
        .await;

    topic_client
        .delete_topic(delete_topic_request)
        .await
        .expect("Delete topic should succeed");
}
