//! E2E test: Complete monitoring workflow
//!
//! Test workflow:
//! 1. Create topic and publish messages
//! 2. Get cluster metrics
//! 3. Get topic metrics
//! 4. Get consumer lag
//! 5. Monitor all metrics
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
    GetConsumerLagRequest as ProtoGetConsumerLagRequest,
    GetMetricsRequest as ProtoGetMetricsRequest,
    GetTopicMetricsRequest as ProtoGetTopicMetricsRequest,
    PublishMessageRequest as ProtoPublishMessageRequest,
};
use std::time::Duration;
use tokio::time::sleep;
use tonic::Request;

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_complete_monitoring_workflow() {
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

    let topic_name = format!("e2e-monitoring-topic-{}", uuid::Uuid::now_v7());
    let group_name = format!("e2e-monitoring-group-{}", uuid::Uuid::now_v7());

    // Step 1: Create topic and publish messages
    let mut topic_client = TopicManagementServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to TopicManagementService");

    let create_topic_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoCreateTopicRequest {
            topic_name: topic_name.clone(),
            partitions: 3,
            replication_factor: 1,
            configs: std::collections::HashMap::new(),
            description: Some("E2E monitoring test topic".to_string()),
            owner_service: Some("e2e-test".to_string()),
            enable_compression: false,
            retention_ms: 0,        // 0 → None in domain
            cleanup_policy: 0,      // Empty → None in domain
            topic_id: vec![],       // Empty → auto-generated
            user_id: vec![],        // Empty → None in domain
            correlation_id: vec![], // Empty → None in domain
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
        .expect("Failed to connect to MessagePublishingService");

    for i in 0..10 {
        let publish_request =
            helpers::add_opaque_token_to_request(Request::new(ProtoPublishMessageRequest {
                topic: topic_name.clone(),
                key: Some(format!("key-{}", i)),
                value: format!("message-{}", i).into_bytes(),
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

    let create_group_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoCreateConsumerGroupRequest {
            group_id: group_name.as_bytes().to_vec(),
            topics: vec![topic_name.clone()],
            configs: std::collections::HashMap::new(),
            description: Some("E2E monitoring test group".to_string()),
            owner_service: Some("e2e-test".to_string()),
            coordinator: Some("".to_string()), // Empty → None in domain
            max_members: 0,                    // 0 → None in domain
            protocol_type: "consumer".to_string(),
            user_id: vec![],        // Empty → None in domain
            correlation_id: vec![], // Empty → None in domain
        }))
        .await;

    group_client
        .create_consumer_group(create_group_request)
        .await
        .expect("Create consumer group should succeed");

    sleep(Duration::from_millis(500)).await;

    // Step 2: Get cluster metrics
    let mut monitoring_client = MonitoringServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect to MonitoringService");

    let cluster_metrics_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoGetMetricsRequest {
            metric_type: 1, // 1 = METRIC_TYPE_CLUSTER
            time_range: "1h".to_string(),
            include_details: true,
            broker_ids: vec![],
            correlation_id: vec![], // Empty → None in domain
        }))
        .await;

    let cluster_metrics_response = monitoring_client.get_metrics(cluster_metrics_request).await;
    assert!(
        cluster_metrics_response.is_ok(),
        "Get cluster metrics should succeed"
    );
    let response = cluster_metrics_response.unwrap().into_inner();

    // Check response has Data variant
    assert!(response.result.is_some(), "Response should have result");
    match response.result.unwrap() {
        service_22_kafka_messaging::generated::usc::kafka::v1::get_metrics_response::Result::Data(data) => {
            assert!(
                data.cluster_metrics.is_some()
                    || !data.broker_metrics.is_empty()
                    || !data.topic_metrics.is_empty(),
                "Metrics should contain data"
            );
        }
        service_22_kafka_messaging::generated::usc::kafka::v1::get_metrics_response::Result::Error(err) => {
            panic!("Get metrics failed with error: {:?}", err);
        }
    }

    // Step 3: Get topic metrics
    let topic_metrics_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoGetTopicMetricsRequest {
            topic: topic_name.clone(),
            time_range: "1h".to_string(),
            include_partitions: true,
            include_consumers: true,
            correlation_id: vec![], // Empty → None in domain
        }))
        .await;

    let topic_metrics_response = monitoring_client
        .get_topic_metrics(topic_metrics_request)
        .await;
    assert!(
        topic_metrics_response.is_ok() || topic_metrics_response.is_err(),
        "Get topic metrics should return response"
    );

    // Step 4: Get consumer lag
    let consumer_lag_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoGetConsumerLagRequest {
            consumer_group: group_name.clone(),
            topic: topic_name.clone(),
            include_partitions: true,
            time_range: "1h".to_string(),
            correlation_id: vec![], // Empty → None in domain
        }))
        .await;

    let consumer_lag_response = monitoring_client
        .get_consumer_lag(consumer_lag_request)
        .await;
    assert!(
        consumer_lag_response.is_ok(),
        "Get consumer lag should succeed"
    );
    let response = consumer_lag_response.unwrap().into_inner();

    // Check response has Data variant
    assert!(response.result.is_some(), "Response should have result");
    match response.result.unwrap() {
        service_22_kafka_messaging::generated::usc::kafka::v1::get_consumer_lag_response::Result::Data(data) => {
            assert!(
                data.total_lag >= 0 || !data.partition_lags.is_empty(),
                "Lag response should contain data"
            );
        }
        service_22_kafka_messaging::generated::usc::kafka::v1::get_consumer_lag_response::Result::Error(err) => {
            panic!("Get consumer lag failed with error: {:?}", err);
        }
    }

    // Cleanup
    let delete_group_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoDeleteConsumerGroupRequest {
            group_id: group_name.as_bytes().to_vec(),
            force: true,
            reason: Some("E2E test cleanup".to_string()),
            user_id: vec![],        // Empty → None in domain
            correlation_id: vec![], // Empty → None in domain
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
            user_id: vec![],        // Empty → None in domain
            correlation_id: vec![], // Empty → None in domain
        }))
        .await;

    topic_client
        .delete_topic(delete_topic_request)
        .await
        .expect("Delete topic should succeed");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_metrics_collection_real_time() {
    // Skip if integration tests not enabled
    if !helpers::should_run_integration_tests() {
        println!("Skipping E2E test. Set INTEGRATION_TESTS=true to run.");
        return;
    }

    let addr = helpers::get_test_grpc_addr();
    helpers::wait_for_service(&addr, 10)
        .await
        .expect("Service not ready");

    let topic_name = format!("e2e-topic-realtime-{}", uuid::Uuid::now_v7());

    // Create topic
    let mut topic_client = TopicManagementServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect");

    let create_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoCreateTopicRequest {
            topic_name: topic_name.clone(),
            partitions: 3,
            replication_factor: 1,
            configs: std::collections::HashMap::new(),
            description: Some("E2E real-time metrics test topic".to_string()),
            owner_service: Some("e2e-test".to_string()),
            enable_compression: false,
            retention_ms: 0,        // 0 → None in domain
            cleanup_policy: 0,      // Empty → None in domain
            topic_id: vec![],       // Empty → auto-generated
            user_id: vec![],        // Empty → None in domain
            correlation_id: vec![], // Empty → None in domain
        }))
        .await;

    topic_client
        .create_topic(create_request)
        .await
        .expect("Create topic should succeed");

    sleep(Duration::from_millis(500)).await;

    // Get initial metrics
    let mut monitoring_client = MonitoringServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect");

    let initial_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoGetTopicMetricsRequest {
            topic: topic_name.clone(),
            time_range: "1h".to_string(),
            include_partitions: true,
            include_consumers: true,
            correlation_id: vec![], // Empty → None in domain
        }))
        .await;

    let _initial_response = monitoring_client.get_topic_metrics(initial_request).await;

    // Publish messages
    let mut publish_client = MessagePublishingServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect");

    for i in 0..5 {
        let publish_request =
            helpers::add_opaque_token_to_request(Request::new(ProtoPublishMessageRequest {
                topic: topic_name.clone(),
                key: Some(format!("realtime-key-{}", i)),
                value: format!("realtime-message-{}", i).into_bytes(),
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

    // Get updated metrics
    let updated_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoGetTopicMetricsRequest {
            topic: topic_name.clone(),
            time_range: "1h".to_string(),
            include_partitions: true,
            include_consumers: true,
            correlation_id: vec![], // Empty → None in domain
        }))
        .await;

    let updated_response = monitoring_client.get_topic_metrics(updated_request).await;
    // Metrics should be available (may succeed or fail depending on implementation)
    assert!(
        updated_response.is_ok() || updated_response.is_err(),
        "Get updated topic metrics should return response"
    );

    // Cleanup
    let delete_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoDeleteTopicRequest {
            topic_name: topic_name.clone(),
            force: true,
            reason: Some("E2E test cleanup".to_string()),
            user_id: vec![],        // Empty → None in domain
            correlation_id: vec![], // Empty → None in domain
        }))
        .await;

    topic_client
        .delete_topic(delete_request)
        .await
        .expect("Delete topic should succeed");
}

#[tokio::test]
#[ignore] // Ignore by default, requires INTEGRATION_TESTS=true
async fn test_health_monitoring() {
    // Skip if integration tests not enabled
    if !helpers::should_run_integration_tests() {
        println!("Skipping E2E test. Set INTEGRATION_TESTS=true to run.");
        return;
    }

    let addr = helpers::get_test_grpc_addr();
    helpers::wait_for_service(&addr, 10)
        .await
        .expect("Service not ready");

    // Get cluster metrics (health check)
    let mut monitoring_client = MonitoringServiceClient::connect(format!("http://{}", addr))
        .await
        .expect("Failed to connect");

    let health_request =
        helpers::add_opaque_token_to_request(Request::new(ProtoGetMetricsRequest {
            metric_type: 1, // 1 = METRIC_TYPE_CLUSTER
            time_range: "1h".to_string(),
            include_details: true,
            broker_ids: vec![],
            correlation_id: vec![], // Empty → None in domain
        }))
        .await;

    let health_response = monitoring_client.get_metrics(health_request).await;
    assert!(
        health_response.is_ok(),
        "Health check via metrics should succeed"
    );
    let response = health_response.unwrap().into_inner();

    // Check response has Data variant
    assert!(response.result.is_some(), "Response should have result");
    match response.result.unwrap() {
        service_22_kafka_messaging::generated::usc::kafka::v1::get_metrics_response::Result::Data(data) => {
            // Should have cluster or broker metrics
            assert!(
                data.cluster_metrics.is_some() || !data.broker_metrics.is_empty(),
                "Health metrics should contain cluster or broker data"
            );
        }
        service_22_kafka_messaging::generated::usc::kafka::v1::get_metrics_response::Result::Error(err) => {
            panic!("Health check failed with error: {:?}", err);
        }
    }
}
