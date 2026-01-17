//! Schema registry client
//!
//! Schema registration, evolution, and compatibility checking.

use reqwest::Client;
use std::sync::Arc;
use thiserror::Error;

/// Schema registry errors
#[derive(Debug, Error)]
pub enum SchemaRegistryError {
    #[error("HTTP error: {0}")]
    HttpError(String),
    #[error("Schema error: {0}")]
    SchemaError(String),
}

/// Schema registry client
pub struct SchemaRegistry {
    client: Arc<Client>,
    base_url: String,
}

impl SchemaRegistry {
    /// Create new schema registry client
    pub fn new(base_url: &str) -> Self {
        SchemaRegistry {
            client: Arc::new(Client::new()),
            base_url: base_url.to_string(),
        }
    }

    /// Register schema
    pub async fn register_schema(
        &self,
        subject: &str,
        schema: &str,
    ) -> Result<u32, SchemaRegistryError> {
        let url = format!("{}/subjects/{}/versions", self.base_url, subject);
        let response = self
            .client
            .post(&url)
            .json(&serde_json::json!({ "schema": schema }))
            .send()
            .await
            .map_err(|e| SchemaRegistryError::HttpError(e.to_string()))?;
        let result: serde_json::Value = response
            .json()
            .await
            .map_err(|e| SchemaRegistryError::HttpError(e.to_string()))?;
        result["id"]
            .as_u64()
            .map(|id| id as u32)
            .ok_or_else(|| SchemaRegistryError::SchemaError("Invalid response".to_string()))
    }

    /// Get schema by subject and version
    pub async fn get_schema(
        &self,
        subject: &str,
        version: Option<u32>,
    ) -> Result<(String, u32), SchemaRegistryError> {
        let url = if let Some(v) = version {
            format!("{}/subjects/{}/versions/{}", self.base_url, subject, v)
        } else {
            format!("{}/subjects/{}/versions/latest", self.base_url, subject)
        };

        let response = self
            .client
            .get(&url)
            .send()
            .await
            .map_err(|e| SchemaRegistryError::HttpError(e.to_string()))?;

        if !response.status().is_success() {
            return Err(SchemaRegistryError::HttpError(format!(
                "Schema registry returned status: {}",
                response.status()
            )));
        }

        let result: serde_json::Value = response
            .json()
            .await
            .map_err(|e| SchemaRegistryError::HttpError(e.to_string()))?;

        let schema = result["schema"]
            .as_str()
            .ok_or_else(|| SchemaRegistryError::SchemaError("Missing schema field".to_string()))?
            .to_string();

        let version = result["version"]
            .as_u64()
            .map(|v| v as u32)
            .ok_or_else(|| SchemaRegistryError::SchemaError("Missing version field".to_string()))?;

        Ok((schema, version))
    }

    /// List all subjects (schemas)
    pub async fn list_subjects(&self) -> Result<Vec<String>, SchemaRegistryError> {
        let url = format!("{}/subjects", self.base_url);
        let response = self
            .client
            .get(&url)
            .send()
            .await
            .map_err(|e| SchemaRegistryError::HttpError(e.to_string()))?;

        if !response.status().is_success() {
            return Err(SchemaRegistryError::HttpError(format!(
                "Schema registry returned status: {}",
                response.status()
            )));
        }

        let subjects: Vec<String> = response
            .json()
            .await
            .map_err(|e| SchemaRegistryError::HttpError(e.to_string()))?;

        Ok(subjects)
    }

    /// Delete schema version
    pub async fn delete_schema_version(
        &self,
        subject: &str,
        version: Option<u32>,
    ) -> Result<Vec<u32>, SchemaRegistryError> {
        let url = if let Some(v) = version {
            format!("{}/subjects/{}/versions/{}", self.base_url, subject, v)
        } else {
            format!("{}/subjects/{}", self.base_url, subject)
        };

        let response = self
            .client
            .delete(&url)
            .send()
            .await
            .map_err(|e| SchemaRegistryError::HttpError(e.to_string()))?;

        if !response.status().is_success() {
            return Err(SchemaRegistryError::HttpError(format!(
                "Schema registry returned status: {}",
                response.status()
            )));
        }

        let versions: Vec<u32> = response
            .json()
            .await
            .map_err(|e| SchemaRegistryError::HttpError(e.to_string()))?;

        Ok(versions)
    }

    /// Check schema compatibility
    pub async fn check_compatibility(
        &self,
        subject: &str,
        schema: &str,
        version: Option<u32>,
    ) -> Result<bool, SchemaRegistryError> {
        let url = if let Some(v) = version {
            format!(
                "{}/compatibility/subjects/{}/versions/{}",
                self.base_url, subject, v
            )
        } else {
            format!(
                "{}/compatibility/subjects/{}/versions/latest",
                self.base_url, subject
            )
        };

        let response = self
            .client
            .post(&url)
            .json(&serde_json::json!({ "schema": schema }))
            .send()
            .await
            .map_err(|e| SchemaRegistryError::HttpError(e.to_string()))?;

        if !response.status().is_success() {
            return Err(SchemaRegistryError::HttpError(format!(
                "Schema registry returned status: {}",
                response.status()
            )));
        }

        let result: serde_json::Value = response
            .json()
            .await
            .map_err(|e| SchemaRegistryError::HttpError(e.to_string()))?;

        result["is_compatible"]
            .as_bool()
            .ok_or_else(|| SchemaRegistryError::SchemaError("Invalid response format".to_string()))
    }

    /// Get schema by ID
    pub async fn get_schema_by_id(&self, schema_id: u32) -> Result<String, SchemaRegistryError> {
        let url = format!("{}/schemas/ids/{}", self.base_url, schema_id);
        let response = self
            .client
            .get(&url)
            .send()
            .await
            .map_err(|e| SchemaRegistryError::HttpError(e.to_string()))?;

        if !response.status().is_success() {
            return Err(SchemaRegistryError::HttpError(format!(
                "Schema registry returned status: {}",
                response.status()
            )));
        }

        let result: serde_json::Value = response
            .json()
            .await
            .map_err(|e| SchemaRegistryError::HttpError(e.to_string()))?;

        result["schema"]
            .as_str()
            .ok_or_else(|| SchemaRegistryError::SchemaError("Missing schema field".to_string()))
            .map(|s| s.to_string())
    }
}
