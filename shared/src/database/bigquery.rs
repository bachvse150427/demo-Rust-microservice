//! BigQuery database support
//!
//! Query execution, dataset/table management, và health checks.
//!
//! Uses Google Cloud BigQuery REST API v2 for all operations.

use crate::errors::{Error, ErrorCode, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Duration;
use tokio::time::timeout;
use tracing::{debug, info, warn};

/// BigQuery client configuration
#[derive(Debug, Clone)]
pub struct BigQueryConfig {
    pub project_id: String,
    pub dataset_id: String,
    pub credentials_path: Option<String>,
    pub location: Option<String>,
    pub timeout: Duration,
}

impl Default for BigQueryConfig {
    fn default() -> Self {
        Self {
            project_id: String::new(),
            dataset_id: String::new(),
            credentials_path: None,
            location: Some("US".to_string()),
            timeout: Duration::from_secs(30),
        }
    }
}

/// BigQuery query result
#[derive(Debug, Clone)]
pub struct BigQueryResult {
    pub rows: Vec<HashMap<String, serde_json::Value>>,
    pub total_rows: usize,
    pub job_id: Option<String>,
}

/// BigQuery REST API response types
#[derive(Debug, Serialize, Deserialize)]
struct QueryRequest {
    query: String,
    use_legacy_sql: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    default_dataset: Option<DatasetReference>,
}

#[derive(Debug, Serialize, Deserialize)]
struct DatasetReference {
    project_id: String,
    dataset_id: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct QueryResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    job_reference: Option<JobReference>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rows: Option<Vec<TableRow>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_rows: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    job_complete: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    errors: Option<Vec<ErrorProto>>,
}

#[derive(Debug, Serialize, Deserialize)]
struct JobReference {
    #[serde(skip_serializing_if = "Option::is_none")]
    job_id: Option<String>,
    project_id: String,
    location: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct TableRow {
    f: Vec<TableCell>,
}

#[derive(Debug, Serialize, Deserialize)]
struct TableCell {
    v: serde_json::Value,
}

#[derive(Debug, Serialize, Deserialize)]
struct ErrorProto {
    message: String,
    reason: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct DatasetRequest {
    dataset_reference: DatasetReference,
    location: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct TableRequest {
    table_reference: TableReference,
    schema: Option<TableSchema>,
}

#[derive(Debug, Serialize, Deserialize)]
struct TableReference {
    project_id: String,
    dataset_id: String,
    table_id: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct TableSchema {
    fields: Vec<TableFieldSchema>,
}

#[derive(Debug, Serialize, Deserialize)]
struct TableFieldSchema {
    name: String,
    r#type: String,
    mode: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct InsertRequest {
    rows: Vec<RowData>,
}

#[derive(Debug, Serialize, Deserialize)]
struct RowData {
    json: serde_json::Value,
}

/// BigQuery client
pub struct BigQueryClient {
    config: BigQueryConfig,
    client: reqwest::Client,
    access_token: Option<String>,
}

impl BigQueryClient {
    /// Create new BigQuery client
    pub fn new(config: BigQueryConfig) -> Result<Self> {
        if config.project_id.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Project ID is required",
            ));
        }

        let client = reqwest::Client::builder()
            .timeout(config.timeout)
            .build()
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create HTTP client: {}", e),
                )
            })?;

        Ok(Self {
            config,
            client,
            access_token: None,
        })
    }

    /// Get access token for authentication
    /// In production, use service account credentials
    async fn get_access_token(&mut self) -> Result<String> {
        // If credentials_path is provided, use service account authentication
        // For now, return error if no credentials
        if self.config.credentials_path.is_none() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "BigQuery credentials_path is required. Set GOOGLE_APPLICATION_CREDENTIALS or provide credentials_path in config",
            ));
        }

        // In production, implement service account authentication
        // For now, use environment variable GOOGLE_APPLICATION_CREDENTIALS
        // or implement OAuth2 flow with service account
        Err(Error::new(
            ErrorCode::InternalError,
            "BigQuery authentication not fully implemented. Use GOOGLE_APPLICATION_CREDENTIALS environment variable or implement service account authentication",
        ))
    }

    /// Build BigQuery API URL
    fn api_url(&self, path: &str) -> String {
        format!(
            "https://bigquery.googleapis.com/bigquery/v2/projects/{}{}",
            self.config.project_id, path
        )
    }

    /// Get authorization header
    async fn get_auth_header(&mut self) -> Result<String> {
        // Try to get access token from environment or credentials
        if std::env::var("GOOGLE_APPLICATION_CREDENTIALS").is_ok() {
            // If credentials file is set, we need to load and authenticate
            // For now, return error to indicate authentication is required
            return Err(Error::new(
                ErrorCode::InternalError,
                "BigQuery authentication requires service account implementation. Please implement OAuth2 service account flow or use gcloud auth application-default login",
            ));
        }

        // Try to get access token from cache
        if let Some(token) = &self.access_token {
            // Pre-allocate with "Bearer " (7 chars) + token length
            let mut auth = String::with_capacity(7 + token.len());
            auth.push_str("Bearer ");
            auth.push_str(token);
            return Ok(auth);
        }

        // Get new access token
        let new_token = self.get_access_token().await?;
        let token_clone = new_token.clone();
        self.access_token = Some(new_token);
        let mut auth = String::with_capacity(7 + token_clone.len());
        auth.push_str("Bearer ");
        auth.push_str(&token_clone);
        Ok(auth)
    }

    /// Execute query
    pub async fn query(&mut self, query: &str) -> Result<BigQueryResult> {
        info!(query_length = query.len(), "Executing BigQuery query");

        if query.is_empty() {
            return Err(Error::new(ErrorCode::InvalidInput, "Query cannot be empty"));
        }

        let url = self.api_url("/queries");
        let auth_header = self.get_auth_header().await?;

        let request = QueryRequest {
            query: query.to_string(),
            use_legacy_sql: false,
            default_dataset: Some(DatasetReference {
                project_id: self.config.project_id.clone(),
                dataset_id: self.config.dataset_id.clone(),
            }),
        };

        let response = self
            .client
            .post(&url)
            .header("Authorization", &auth_header)
            .header("Content-Type", "application/json")
            .json(&request)
            .send()
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("BigQuery API request failed: {}", e),
                )
            })?;

        if !response.status().is_success() {
            let status = response.status();
            let error_text = response
                .text()
                .await
                .unwrap_or_else(|_| "Unknown error".to_string());
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("BigQuery API error ({}): {}", status, error_text),
            ));
        }

        let query_response: QueryResponse = response.json().await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to parse BigQuery response: {}", e),
            )
        })?;

        // Check for errors in response
        if let Some(errors) = &query_response.errors {
            let error_messages: Vec<String> = errors.iter().map(|e| e.message.clone()).collect();
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("BigQuery query errors: {}", error_messages.join(", ")),
            ));
        }

        // Convert response to BigQueryResult
        let rows = query_response
            .rows
            .unwrap_or_default()
            .into_iter()
            .map(|row| {
                let mut map = HashMap::with_capacity(row.f.len());
                // Note: BigQuery returns rows with field names in schema
                // For simplicity, we'll use index-based access
                // In production, you'd want to match with schema fields
                for (i, cell) in row.f.iter().enumerate() {
                    map.insert(format!("field_{}", i), cell.v.clone());
                }
                map
            })
            .collect();

        let total_rows = query_response
            .total_rows
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(0);

        let job_id = query_response.job_reference.and_then(|jr| jr.job_id);

        info!(
            total_rows = total_rows,
            job_id = ?job_id,
            "BigQuery query executed successfully"
        );

        Ok(BigQueryResult {
            rows,
            total_rows,
            job_id,
        })
    }

    /// Create dataset
    pub async fn create_dataset(&mut self, dataset_id: &str) -> Result<()> {
        info!(dataset_id = %dataset_id, "Creating BigQuery dataset");

        if dataset_id.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Dataset ID is required",
            ));
        }

        let url = self.api_url(&format!("/datasets?dataset_id={}", dataset_id));
        let auth_header = self.get_auth_header().await?;

        let request = DatasetRequest {
            dataset_reference: DatasetReference {
                project_id: self.config.project_id.clone(),
                dataset_id: dataset_id.to_string(),
            },
            location: self.config.location.clone(),
        };

        let response = self
            .client
            .post(&url)
            .header("Authorization", &auth_header)
            .header("Content-Type", "application/json")
            .json(&request)
            .send()
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("BigQuery API request failed: {}", e),
                )
            })?;

        if !response.status().is_success() {
            let status = response.status();
            // 409 Conflict means dataset already exists, which is OK
            if status == 409 {
                info!(dataset_id = %dataset_id, "BigQuery dataset already exists");
                return Ok(());
            }
            let error_text = response
                .text()
                .await
                .unwrap_or_else(|_| "Unknown error".to_string());
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("BigQuery API error ({}): {}", status, error_text),
            ));
        }

        info!(dataset_id = %dataset_id, "BigQuery dataset created successfully");
        Ok(())
    }

    /// Create table
    pub async fn create_table(
        &mut self,
        dataset_id: &str,
        table_id: &str,
        schema: &serde_json::Value,
    ) -> Result<()> {
        info!(
            dataset_id = %dataset_id,
            table_id = %table_id,
            "Creating BigQuery table"
        );

        if dataset_id.is_empty() || table_id.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Dataset ID and Table ID are required",
            ));
        }

        let url = self.api_url(&format!(
            "/datasets/{}/tables?table_id={}",
            dataset_id, table_id
        ));
        let auth_header = self.get_auth_header().await?;

        // Convert JSON schema to TableSchema
        let fields = if let Some(fields_array) = schema.get("fields").and_then(|v| v.as_array()) {
            fields_array
                .iter()
                .filter_map(|field| {
                    let name = field.get("name")?.as_str()?.to_string();
                    let field_type = field.get("type")?.as_str()?.to_string();
                    let mode = field
                        .get("mode")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string());
                    Some(TableFieldSchema {
                        name,
                        r#type: field_type,
                        mode,
                    })
                })
                .collect()
        } else {
            vec![] // Empty schema - BigQuery will infer from data
        };

        let request = TableRequest {
            table_reference: TableReference {
                project_id: self.config.project_id.clone(),
                dataset_id: dataset_id.to_string(),
                table_id: table_id.to_string(),
            },
            schema: if fields.is_empty() {
                None
            } else {
                Some(TableSchema { fields })
            },
        };

        let response = self
            .client
            .post(&url)
            .header("Authorization", &auth_header)
            .header("Content-Type", "application/json")
            .json(&request)
            .send()
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("BigQuery API request failed: {}", e),
                )
            })?;

        if !response.status().is_success() {
            let status = response.status();
            // 409 Conflict means table already exists, which is OK
            if status == 409 {
                info!(
                    dataset_id = %dataset_id,
                    table_id = %table_id,
                    "BigQuery table already exists"
                );
                return Ok(());
            }
            let error_text = response
                .text()
                .await
                .unwrap_or_else(|_| "Unknown error".to_string());
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("BigQuery API error ({}): {}", status, error_text),
            ));
        }

        info!(
            dataset_id = %dataset_id,
            table_id = %table_id,
            "BigQuery table created successfully"
        );
        Ok(())
    }

    /// Insert rows
    pub async fn insert_rows(
        &mut self,
        dataset_id: &str,
        table_id: &str,
        rows: &[serde_json::Value],
    ) -> Result<()> {
        info!(
            dataset_id = %dataset_id,
            table_id = %table_id,
            row_count = rows.len(),
            "Inserting rows into BigQuery table"
        );

        if rows.is_empty() {
            return Err(Error::new(ErrorCode::InvalidInput, "Rows cannot be empty"));
        }

        let url = self.api_url(&format!(
            "/datasets/{}/tables/{}/insertAll",
            dataset_id, table_id
        ));
        let auth_header = self.get_auth_header().await?;

        let insert_rows: Vec<RowData> = rows
            .iter()
            .map(|row| RowData { json: row.clone() })
            .collect();

        let request = InsertRequest { rows: insert_rows };

        let response = self
            .client
            .post(&url)
            .header("Authorization", &auth_header)
            .header("Content-Type", "application/json")
            .json(&request)
            .send()
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("BigQuery API request failed: {}", e),
                )
            })?;

        if !response.status().is_success() {
            let status = response.status();
            let error_text = response
                .text()
                .await
                .unwrap_or_else(|_| "Unknown error".to_string());
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("BigQuery API error ({}): {}", status, error_text),
            ));
        }

        info!(
            dataset_id = %dataset_id,
            table_id = %table_id,
            row_count = rows.len(),
            "Rows inserted successfully"
        );
        Ok(())
    }

    /// Health check
    pub async fn health_check(&mut self) -> Result<()> {
        debug!("Performing BigQuery health check");

        // Execute a simple query to check connectivity
        match timeout(Duration::from_secs(5), self.query("SELECT 1")).await {
            Ok(Ok(_)) => {
                debug!("BigQuery health check passed");
                Ok(())
            }
            Ok(Err(e)) => {
                warn!(error = %e, "BigQuery health check failed");
                Err(e)
            }
            Err(_) => {
                warn!("BigQuery health check timeout");
                Err(Error::new(
                    ErrorCode::Timeout,
                    "BigQuery health check timeout",
                ))
            }
        }
    }

    /// Ping connection
    pub async fn ping(&mut self) -> Result<()> {
        self.health_check().await
    }
}
