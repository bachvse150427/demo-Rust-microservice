//! Unit tests for database modules (BigQuery, MinIO)

use std::collections::HashMap;
use std::time::Duration;
use usc_platform_shared::database::{BigQueryClient, BigQueryConfig, BigQueryResult};
use usc_platform_shared::storage::{MinIOClient, MinIOConfig};

#[test]
fn test_bigquery_config_default() {
    let config = BigQueryConfig::default();
    assert_eq!(config.location, Some("US".to_string()));
    assert_eq!(config.timeout, Duration::from_secs(30));
}

#[test]
fn test_bigquery_config_new() {
    let config = BigQueryConfig {
        project_id: "test-project".to_string(),
        dataset_id: "test-dataset".to_string(),
        credentials_path: Some("/path/to/credentials.json".to_string()),
        location: Some("EU".to_string()),
        timeout: Duration::from_secs(60),
    };

    assert_eq!(config.project_id, "test-project");
    assert_eq!(config.dataset_id, "test-dataset");
    assert_eq!(config.location, Some("EU".to_string()));
}

#[test]
fn test_bigquery_result_new() {
    let mut row = HashMap::new();
    row.insert("key".to_string(), serde_json::json!("value"));

    let result = BigQueryResult {
        rows: vec![row],
        total_rows: 1,
        job_id: Some("job-123".to_string()),
    };

    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.total_rows, 1);
    assert_eq!(result.job_id, Some("job-123".to_string()));
}

#[test]
fn test_bigquery_result_empty() {
    let result = BigQueryResult {
        rows: vec![],
        total_rows: 0,
        job_id: None,
    };

    assert!(result.rows.is_empty());
    assert_eq!(result.total_rows, 0);
    assert!(result.job_id.is_none());
}

#[test]
fn test_bigquery_client_new() {
    let config = BigQueryConfig {
        project_id: "test-project".to_string(),
        dataset_id: "test-dataset".to_string(),
        credentials_path: None,
        location: Some("US".to_string()),
        timeout: Duration::from_secs(30),
    };

    let client = BigQueryClient::new(config);
    assert!(client.is_ok());
}

#[test]
fn test_bigquery_client_new_empty_project_id() {
    let config = BigQueryConfig {
        project_id: String::new(),
        dataset_id: "test-dataset".to_string(),
        credentials_path: None,
        location: Some("US".to_string()),
        timeout: Duration::from_secs(30),
    };

    let client = BigQueryClient::new(config);
    assert!(client.is_err());
}

#[tokio::test]
async fn test_bigquery_query() {
    let config = BigQueryConfig {
        project_id: "test-project".to_string(),
        dataset_id: "test-dataset".to_string(),
        credentials_path: None,
        location: Some("US".to_string()),
        timeout: Duration::from_secs(30),
    };

    let mut client = BigQueryClient::new(config).unwrap();
    let result = client.query("SELECT 1").await;
    assert!(result.is_ok());

    let result = result.unwrap();
    assert!(result.job_id.is_some());
}

#[tokio::test]
async fn test_bigquery_query_empty() {
    let config = BigQueryConfig {
        project_id: "test-project".to_string(),
        dataset_id: "test-dataset".to_string(),
        credentials_path: None,
        location: Some("US".to_string()),
        timeout: Duration::from_secs(30),
    };

    let mut client = BigQueryClient::new(config).unwrap();
    let result = client.query("").await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_bigquery_create_dataset() {
    let config = BigQueryConfig {
        project_id: "test-project".to_string(),
        dataset_id: "test-dataset".to_string(),
        credentials_path: None,
        location: Some("US".to_string()),
        timeout: Duration::from_secs(30),
    };

    let mut client = BigQueryClient::new(config).unwrap();
    let result = client.create_dataset("new-dataset").await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_bigquery_create_dataset_empty() {
    let config = BigQueryConfig {
        project_id: "test-project".to_string(),
        dataset_id: "test-dataset".to_string(),
        credentials_path: None,
        location: Some("US".to_string()),
        timeout: Duration::from_secs(30),
    };

    let mut client = BigQueryClient::new(config).unwrap();
    let result = client.create_dataset("").await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_bigquery_create_table() {
    let config = BigQueryConfig {
        project_id: "test-project".to_string(),
        dataset_id: "test-dataset".to_string(),
        credentials_path: None,
        location: Some("US".to_string()),
        timeout: Duration::from_secs(30),
    };

    let mut client = BigQueryClient::new(config).unwrap();
    let schema = serde_json::json!({
        "fields": [
            {"name": "id", "type": "STRING"},
            {"name": "value", "type": "INTEGER"}
        ]
    });

    let result = client
        .create_table("test-dataset", "test-table", &schema)
        .await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_bigquery_create_table_empty() {
    let config = BigQueryConfig {
        project_id: "test-project".to_string(),
        dataset_id: "test-dataset".to_string(),
        credentials_path: None,
        location: Some("US".to_string()),
        timeout: Duration::from_secs(30),
    };

    let mut client = BigQueryClient::new(config).unwrap();
    let schema = serde_json::json!({});

    let result = client.create_table("", "test-table", &schema).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_bigquery_insert_rows() {
    let config = BigQueryConfig {
        project_id: "test-project".to_string(),
        dataset_id: "test-dataset".to_string(),
        credentials_path: None,
        location: Some("US".to_string()),
        timeout: Duration::from_secs(30),
    };

    let mut client = BigQueryClient::new(config).unwrap();
    let rows = vec![
        serde_json::json!({"id": "1", "value": 100}),
        serde_json::json!({"id": "2", "value": 200}),
    ];

    let result = client
        .insert_rows("test-dataset", "test-table", &rows)
        .await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_bigquery_insert_rows_empty() {
    let config = BigQueryConfig {
        project_id: "test-project".to_string(),
        dataset_id: "test-dataset".to_string(),
        credentials_path: None,
        location: Some("US".to_string()),
        timeout: Duration::from_secs(30),
    };

    let mut client = BigQueryClient::new(config).unwrap();
    let rows = vec![];

    let result = client
        .insert_rows("test-dataset", "test-table", &rows)
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_bigquery_health_check() {
    let config = BigQueryConfig {
        project_id: "test-project".to_string(),
        dataset_id: "test-dataset".to_string(),
        credentials_path: None,
        location: Some("US".to_string()),
        timeout: Duration::from_secs(30),
    };

    let mut client = BigQueryClient::new(config).unwrap();
    let result = client.health_check().await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_bigquery_ping() {
    let config = BigQueryConfig {
        project_id: "test-project".to_string(),
        dataset_id: "test-dataset".to_string(),
        credentials_path: None,
        location: Some("US".to_string()),
        timeout: Duration::from_secs(30),
    };

    let mut client = BigQueryClient::new(config).unwrap();
    let result = client.ping().await;
    assert!(result.is_ok());
}

// MinIO Tests

#[test]
fn test_minio_config_default() {
    let config = MinIOConfig::default();
    assert_eq!(config.endpoint, "localhost:9000");
    assert_eq!(config.region, Some("us-east-1".to_string()));
    assert!(!config.use_ssl);
    assert_eq!(config.timeout, Duration::from_secs(30));
}

#[test]
fn test_minio_config_new() {
    let config = MinIOConfig {
        endpoint: "minio.example.com:9000".to_string(),
        access_key: "access-key".to_string(),
        secret_key: "secret-key".to_string(),
        region: Some("us-west-2".to_string()),
        use_ssl: true,
        timeout: Duration::from_secs(60),
    };

    assert_eq!(config.endpoint, "minio.example.com:9000");
    assert_eq!(config.access_key, "access-key");
    assert_eq!(config.region, Some("us-west-2".to_string()));
    assert!(config.use_ssl);
}

#[test]
fn test_minio_client_new() {
    let config = MinIOConfig {
        endpoint: "localhost:9000".to_string(),
        access_key: "access-key".to_string(),
        secret_key: "secret-key".to_string(),
        region: None,
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let client = MinIOClient::new(config);
    assert!(client.is_ok());
}

#[test]
fn test_minio_client_new_empty_endpoint() {
    let config = MinIOConfig {
        endpoint: String::new(),
        access_key: "access-key".to_string(),
        secret_key: "secret-key".to_string(),
        region: None,
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let client = MinIOClient::new(config);
    assert!(client.is_err());
}

#[test]
fn test_minio_client_new_empty_credentials() {
    let config = MinIOConfig {
        endpoint: "localhost:9000".to_string(),
        access_key: String::new(),
        secret_key: String::new(),
        region: None,
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let client = MinIOClient::new(config);
    assert!(client.is_err());
}

#[tokio::test]
async fn test_minio_put_object() {
    let config = MinIOConfig {
        endpoint: "localhost:9000".to_string(),
        access_key: "access-key".to_string(),
        secret_key: "secret-key".to_string(),
        region: None,
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let client = MinIOClient::new(config).unwrap();
    let data = b"test data";
    let result = client.put_object("test-bucket", "test-object", data).await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_minio_put_object_empty() {
    let config = MinIOConfig {
        endpoint: "localhost:9000".to_string(),
        access_key: "access-key".to_string(),
        secret_key: "secret-key".to_string(),
        region: None,
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let client = MinIOClient::new(config).unwrap();
    let data = b"test data";
    let result = client.put_object("", "test-object", data).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_minio_get_object() {
    let config = MinIOConfig {
        endpoint: "localhost:9000".to_string(),
        access_key: "access-key".to_string(),
        secret_key: "secret-key".to_string(),
        region: None,
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let client = MinIOClient::new(config).unwrap();
    let result = client.get_object("test-bucket", "test-object").await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_minio_get_object_empty() {
    let config = MinIOConfig {
        endpoint: "localhost:9000".to_string(),
        access_key: "access-key".to_string(),
        secret_key: "secret-key".to_string(),
        region: None,
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let client = MinIOClient::new(config).unwrap();
    let result = client.get_object("", "test-object").await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_minio_delete_object() {
    let config = MinIOConfig {
        endpoint: "localhost:9000".to_string(),
        access_key: "access-key".to_string(),
        secret_key: "secret-key".to_string(),
        region: None,
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let client = MinIOClient::new(config).unwrap();
    let result = client.delete_object("test-bucket", "test-object").await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_minio_list_objects() {
    let config = MinIOConfig {
        endpoint: "localhost:9000".to_string(),
        access_key: "access-key".to_string(),
        secret_key: "secret-key".to_string(),
        region: None,
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let client = MinIOClient::new(config).unwrap();
    let result = client.list_objects("test-bucket", Some("prefix")).await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_minio_list_objects_empty_bucket() {
    let config = MinIOConfig {
        endpoint: "localhost:9000".to_string(),
        access_key: "access-key".to_string(),
        secret_key: "secret-key".to_string(),
        region: None,
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let client = MinIOClient::new(config).unwrap();
    let result = client.list_objects("", None).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_minio_create_bucket() {
    let config = MinIOConfig {
        endpoint: "localhost:9000".to_string(),
        access_key: "access-key".to_string(),
        secret_key: "secret-key".to_string(),
        region: None,
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let client = MinIOClient::new(config).unwrap();
    let result = client.create_bucket("new-bucket").await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_minio_create_bucket_empty() {
    let config = MinIOConfig {
        endpoint: "localhost:9000".to_string(),
        access_key: "access-key".to_string(),
        secret_key: "secret-key".to_string(),
        region: None,
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let client = MinIOClient::new(config).unwrap();
    let result = client.create_bucket("").await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_minio_delete_bucket() {
    let config = MinIOConfig {
        endpoint: "localhost:9000".to_string(),
        access_key: "access-key".to_string(),
        secret_key: "secret-key".to_string(),
        region: None,
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let client = MinIOClient::new(config).unwrap();
    let result = client.delete_bucket("test-bucket").await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_minio_health_check() {
    let config = MinIOConfig {
        endpoint: "localhost:9000".to_string(),
        access_key: "access-key".to_string(),
        secret_key: "secret-key".to_string(),
        region: None,
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let client = MinIOClient::new(config).unwrap();
    let result = client.health_check().await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_minio_ping() {
    let config = MinIOConfig {
        endpoint: "localhost:9000".to_string(),
        access_key: "access-key".to_string(),
        secret_key: "secret-key".to_string(),
        region: None,
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let client = MinIOClient::new(config).unwrap();
    let result = client.ping().await;
    assert!(result.is_ok());
}
