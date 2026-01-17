//! Example: Database Clients (BigQuery & MinIO)
//!
//! Chạy: cargo run --example database_example

use std::time::Duration;
use tracing::info;
use usc_platform_shared::database::{BigQueryClient, BigQueryConfig};
use usc_platform_shared::storage::{MinIOClient, MinIOConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    info!("💾 Database Clients Example");

    // 1. BigQuery
    info!("--- BigQuery ---");
    let bigquery_config = BigQueryConfig {
        project_id: "my-project".to_string(),
        dataset_id: "my_dataset".to_string(),
        credentials_path: None,
        location: Some("US".to_string()),
        timeout: Duration::from_secs(30),
    };

    let mut bigquery = BigQueryClient::new(bigquery_config)?;
    info!("✅ BigQuery client created");

    // Execute query
    // Note: Requires GOOGLE_APPLICATION_CREDENTIALS environment variable
    // or service account authentication to be implemented
    let query_result = match bigquery.query("SELECT 1").await {
        Ok(r) => r,
        Err(e) => {
            info!("⚠️  BigQuery query failed (authentication required): {}", e);
            info!("ℹ️  Set GOOGLE_APPLICATION_CREDENTIALS or implement service account auth");
            return Ok(());
        }
    };
    info!("✅ Query executed, job_id: {:?}", query_result.job_id);
    info!("   Total rows: {}", query_result.total_rows);

    // Create dataset
    if let Err(e) = bigquery.create_dataset("new_dataset").await {
        info!("⚠️  BigQuery create_dataset failed: {}", e);
    } else {
        info!("✅ Dataset created");
    }

    // Create table
    let schema = serde_json::json!({
        "fields": [
            {"name": "id", "type": "STRING"},
            {"name": "name", "type": "STRING"},
            {"name": "age", "type": "INTEGER"}
        ]
    });
    if let Err(e) = bigquery.create_table("new_dataset", "users", &schema).await {
        info!("⚠️  BigQuery create_table failed: {}", e);
    } else {
        info!("✅ Table created");
    }

    // Insert rows
    let rows = vec![
        serde_json::json!({"id": "1", "name": "Alice", "age": 30}),
        serde_json::json!({"id": "2", "name": "Bob", "age": 25}),
    ];
    if let Err(e) = bigquery.insert_rows("new_dataset", "users", &rows).await {
        info!("⚠️  BigQuery insert_rows failed: {}", e);
    } else {
        info!("✅ Rows inserted");
    }

    // Health check
    if let Err(e) = bigquery.health_check().await {
        info!("⚠️  BigQuery health_check failed: {}", e);
    } else {
        info!("✅ BigQuery health check passed");
    }

    // 2. MinIO
    info!("--- MinIO ---");
    let minio_config = MinIOConfig {
        endpoint: "localhost:9000".to_string(),
        access_key: "minioadmin".to_string(),
        secret_key: "minioadmin".to_string(),
        region: Some("us-east-1".to_string()),
        use_ssl: false,
        timeout: Duration::from_secs(30),
    };

    let minio = MinIOClient::new(minio_config)?;
    info!("✅ MinIO client created");

    // Create bucket
    // Note: Requires MinIO server running
    if let Err(e) = minio.create_bucket("my-bucket").await {
        info!(
            "⚠️  MinIO create_bucket failed (MinIO may not be running): {}",
            e
        );
        info!("ℹ️  This is expected if MinIO is not running. MinIO test skipped.");
        return Ok(());
    }
    info!("✅ Bucket created");

    // Put object
    let data = b"Hello, MinIO!";
    if let Err(e) = minio.put_object("my-bucket", "hello.txt", data).await {
        info!("⚠️  MinIO put_object failed: {}", e);
    } else {
        info!("✅ Object uploaded");
    }

    // Get object
    match minio.get_object("my-bucket", "hello.txt").await {
        Ok(retrieved) => {
            info!("✅ Object retrieved, size: {} bytes", retrieved.len());
        }
        Err(e) => {
            info!("⚠️  MinIO get_object failed: {}", e);
        }
    }

    // List objects
    match minio.list_objects("my-bucket", Some("hello")).await {
        Ok(objects) => {
            info!("✅ Objects listed: {} objects", objects.len());
        }
        Err(e) => {
            info!("⚠️  MinIO list_objects failed: {}", e);
        }
    }

    // Delete object
    if let Err(e) = minio.delete_object("my-bucket", "hello.txt").await {
        info!("⚠️  MinIO delete_object failed: {}", e);
    } else {
        info!("✅ Object deleted");
    }

    // Health check
    if let Err(e) = minio.health_check().await {
        info!("⚠️  MinIO health_check failed: {}", e);
    } else {
        info!("✅ MinIO health check passed");
    }

    Ok(())
}
