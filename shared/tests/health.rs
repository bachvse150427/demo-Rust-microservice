//! Unit tests for health check modules (Kafka, Quickwit, InfluxDB)

use std::time::Duration;
use usc_platform_shared::health::{
    influxdb::InfluxDBHealthChecker, kafka::KafkaConnectionChecker,
    quickwit::QuickwitHealthChecker, HealthChecker,
};

#[test]
fn test_kafka_connection_checker_new() {
    let checker = KafkaConnectionChecker::new("test-kafka", vec!["localhost:9092".to_string()]);

    assert_eq!(checker.name(), "test-kafka");
}

#[test]
fn test_kafka_connection_checker_with_timeout() {
    let checker = KafkaConnectionChecker::new("test-kafka", vec!["localhost:9092".to_string()])
        .with_timeout(Duration::from_secs(10));

    assert_eq!(checker.name(), "test-kafka");
}

#[tokio::test]
async fn test_kafka_connection_checker_check() {
    let checker = KafkaConnectionChecker::new("test-kafka", vec!["localhost:9092".to_string()]);

    let _result = checker.check().await;
    // The check should complete (may be healthy or unhealthy depending on actual connection)
}

#[tokio::test]
async fn test_kafka_connection_checker_check_empty_brokers() {
    let checker = KafkaConnectionChecker::new("test-kafka", vec![]);

    let result = checker.check().await;
    assert!(!result.is_healthy()); // Empty brokers should be unhealthy
}

#[test]
fn test_quickwit_health_checker_new() {
    let checker = QuickwitHealthChecker::new("test-quickwit", "http://localhost:8016");

    assert_eq!(checker.name(), "test-quickwit");
}

#[test]
fn test_quickwit_health_checker_with_timeout() {
    let checker = QuickwitHealthChecker::new("test-quickwit", "http://localhost:8016")
        .with_timeout(Duration::from_secs(10));

    assert_eq!(checker.name(), "test-quickwit");
}

#[tokio::test]
async fn test_quickwit_health_checker_check() {
    let checker = QuickwitHealthChecker::new("test-quickwit", "http://localhost:8016");

    let _result = checker.check().await;
    // The check should complete (may be healthy or unhealthy depending on actual connection)
}

#[tokio::test]
async fn test_quickwit_health_checker_check_empty_address() {
    let checker = QuickwitHealthChecker::new("test-quickwit", "");

    let result = checker.check().await;
    assert!(!result.is_healthy()); // Empty address should be unhealthy
}

#[test]
fn test_influxdb_health_checker_new() {
    let checker = InfluxDBHealthChecker::new("test-influxdb", "http://localhost:8017");

    assert_eq!(checker.name(), "test-influxdb");
}

#[test]
fn test_influxdb_health_checker_with_timeout() {
    let checker = InfluxDBHealthChecker::new("test-influxdb", "http://localhost:8017")
        .with_timeout(Duration::from_secs(10));

    assert_eq!(checker.name(), "test-influxdb");
}

#[tokio::test]
async fn test_influxdb_health_checker_check() {
    let checker = InfluxDBHealthChecker::new("test-influxdb", "http://localhost:8017");

    let _result = checker.check().await;
    // The check should complete (may be healthy or unhealthy depending on actual connection)
}

#[tokio::test]
async fn test_influxdb_health_checker_check_empty_address() {
    let checker = InfluxDBHealthChecker::new("test-influxdb", "");

    let result = checker.check().await;
    assert!(!result.is_healthy()); // Empty address should be unhealthy
}
