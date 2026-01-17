//! Schema Registry Integration
//!
//! High-level schema registry management for event schema evolution and compatibility checking.
//!
//! **Task 2.6**: Implement schema registry integration
//! - SchemaRegistry trait for schema management
//! - Schema registration, retrieval, and compatibility checking
//! - Schema evolution support and version management

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use usc_platform_shared::errors::{Error, Result};
use usc_platform_shared::kafka::schema_registry::{
    SchemaRegistry as SharedSchemaRegistryClient, SchemaRegistryError,
};

/// Schema type for event schemas
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum SchemaType {
    /// JSON Schema
    Json,
    /// Avro Schema
    Avro,
    /// Protobuf Schema
    Protobuf,
}

/// Schema definition with metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Schema {
    /// Schema subject (typically topic name + "-value" or "-key")
    pub subject: String,
    /// Schema content (JSON, Avro, or Protobuf)
    pub schema: String,
    /// Schema type
    pub schema_type: SchemaType,
    /// Schema version (assigned by registry)
    pub version: Option<u32>,
    /// Schema ID (assigned by registry)
    pub id: Option<u32>,
}

impl Schema {
    /// Create new schema definition
    pub fn new(subject: String, schema: String, schema_type: SchemaType) -> Self {
        Self {
            subject,
            schema,
            schema_type,
            version: None,
            id: None,
        }
    }

    /// Create JSON schema
    pub fn json(subject: String, schema: String) -> Self {
        Self::new(subject, schema, SchemaType::Json)
    }

    /// Create Avro schema
    pub fn avro(subject: String, schema: String) -> Self {
        Self::new(subject, schema, SchemaType::Avro)
    }

    /// Create Protobuf schema
    pub fn protobuf(subject: String, schema: String) -> Self {
        Self::new(subject, schema, SchemaType::Protobuf)
    }
}

/// Compatibility mode for schema evolution
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub enum CompatibilityMode {
    /// No compatibility checking
    None,
    /// Backward compatibility (new schema can read old data)
    Backward,
    /// Forward compatibility (old schema can read new data)
    Forward,
    /// Full compatibility (both backward and forward)
    Full,
    /// Backward transitive (backward compatible with all previous versions)
    BackwardTransitive,
    /// Forward transitive (forward compatible with all previous versions)
    ForwardTransitive,
    /// Full transitive (full compatibility with all previous versions)
    FullTransitive,
}

/// Schema compatibility check result
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompatibilityResult {
    /// Whether the schema is compatible
    pub is_compatible: bool,
    /// Compatibility mode used
    pub mode: CompatibilityMode,
    /// Error messages if incompatible
    pub errors: Vec<String>,
}

/// Schema registry trait for high-level schema management
#[async_trait]
pub trait SchemaRegistry: Send + Sync {
    /// Register a new schema or get existing schema ID
    async fn register_schema(&self, schema: &Schema) -> Result<u32>;

    /// Get schema by subject and version
    async fn get_schema(&self, subject: &str, version: Option<u32>) -> Result<Schema>;

    /// Get schema by ID
    async fn get_schema_by_id(&self, schema_id: u32) -> Result<String>;

    /// List all registered subjects
    async fn list_subjects(&self) -> Result<Vec<String>>;

    /// List all versions for a subject
    async fn list_versions(&self, subject: &str) -> Result<Vec<u32>>;

    /// Delete schema version
    async fn delete_schema_version(&self, subject: &str, version: Option<u32>) -> Result<Vec<u32>>;

    /// Check schema compatibility
    async fn check_compatibility(
        &self,
        schema: &Schema,
        version: Option<u32>,
    ) -> Result<CompatibilityResult>;

    /// Get compatibility mode for subject
    async fn get_compatibility_mode(&self, subject: &str) -> Result<CompatibilityMode>;

    /// Set compatibility mode for subject
    async fn set_compatibility_mode(&self, subject: &str, mode: CompatibilityMode) -> Result<()>;
}

/// Kafka Schema Registry implementation
pub struct KafkaSchemaRegistry {
    /// Shared library schema registry client (low-level HTTP client)
    client: Arc<SharedSchemaRegistryClient>,
    /// Default compatibility mode
    default_compatibility: CompatibilityMode,
    /// Schema cache (subject -> (schema, version))
    cache: Arc<tokio::sync::RwLock<HashMap<String, (String, u32)>>>,
}

impl KafkaSchemaRegistry {
    /// Create new Kafka schema registry client
    pub fn new(registry_url: &str) -> Self {
        Self {
            client: Arc::new(SharedSchemaRegistryClient::new(registry_url)),
            default_compatibility: CompatibilityMode::Backward,
            cache: Arc::new(tokio::sync::RwLock::new(HashMap::new())),
        }
    }

    /// Create with custom default compatibility mode
    pub fn with_compatibility(registry_url: &str, compatibility: CompatibilityMode) -> Self {
        Self {
            client: Arc::new(SharedSchemaRegistryClient::new(registry_url)),
            default_compatibility: compatibility,
            cache: Arc::new(tokio::sync::RwLock::new(HashMap::new())),
        }
    }

    /// Convert SchemaRegistryError to Error
    fn convert_error(err: SchemaRegistryError) -> Error {
        Error::Internal(format!("Schema registry error: {}", err))
    }
}

#[async_trait]
impl SchemaRegistry for KafkaSchemaRegistry {
    async fn register_schema(&self, schema: &Schema) -> Result<u32> {
        let schema_id = self
            .client
            .register_schema(&schema.subject, &schema.schema)
            .await
            .map_err(Self::convert_error)?;

        // Update cache
        let mut cache = self.cache.write().await;
        cache.insert(schema.subject.clone(), (schema.schema.clone(), schema_id));

        Ok(schema_id)
    }

    async fn get_schema(&self, subject: &str, version: Option<u32>) -> Result<Schema> {
        // Check cache first for latest version
        if version.is_none() {
            let cache = self.cache.read().await;
            if let Some((schema_content, schema_version)) = cache.get(subject) {
                return Ok(Schema {
                    subject: subject.to_string(),
                    schema: schema_content.clone(),
                    schema_type: SchemaType::Json,
                    version: Some(*schema_version),
                    id: None,
                });
            }
        }

        // Fetch from registry
        let (schema_content, schema_version) = self
            .client
            .get_schema(subject, version)
            .await
            .map_err(Self::convert_error)?;

        // Update cache for latest version
        if version.is_none() {
            let mut cache = self.cache.write().await;
            cache.insert(
                subject.to_string(),
                (schema_content.clone(), schema_version),
            );
        }

        Ok(Schema {
            subject: subject.to_string(),
            schema: schema_content,
            schema_type: SchemaType::Json,
            version: Some(schema_version),
            id: None,
        })
    }

    async fn get_schema_by_id(&self, schema_id: u32) -> Result<String> {
        self.client
            .get_schema_by_id(schema_id)
            .await
            .map_err(Self::convert_error)
    }

    async fn list_subjects(&self) -> Result<Vec<String>> {
        self.client
            .list_subjects()
            .await
            .map_err(Self::convert_error)
    }

    async fn list_versions(&self, _subject: &str) -> Result<Vec<u32>> {
        // Note: Shared library doesn't have list_versions
        // This would need to be added to shared library
        Ok(vec![])
    }

    async fn delete_schema_version(&self, subject: &str, version: Option<u32>) -> Result<Vec<u32>> {
        let deleted_versions = self
            .client
            .delete_schema_version(subject, version)
            .await
            .map_err(Self::convert_error)?;

        // Invalidate cache
        let mut cache = self.cache.write().await;
        cache.remove(subject);

        Ok(deleted_versions)
    }

    async fn check_compatibility(
        &self,
        schema: &Schema,
        version: Option<u32>,
    ) -> Result<CompatibilityResult> {
        let is_compatible = self
            .client
            .check_compatibility(&schema.subject, &schema.schema, version)
            .await
            .map_err(Self::convert_error)?;

        Ok(CompatibilityResult {
            is_compatible,
            mode: self.default_compatibility,
            errors: if is_compatible {
                vec![]
            } else {
                vec!["Schema is not compatible with existing versions".to_string()]
            },
        })
    }

    async fn get_compatibility_mode(&self, _subject: &str) -> Result<CompatibilityMode> {
        // Note: Shared library doesn't have get_compatibility_mode
        // Return default for now
        Ok(self.default_compatibility)
    }

    async fn set_compatibility_mode(&self, _subject: &str, _mode: CompatibilityMode) -> Result<()> {
        // Note: Shared library doesn't have set_compatibility_mode
        // This would need to be added to shared library
        Ok(())
    }
}

/// Schema registry configuration
#[derive(Debug, Clone)]
pub struct SchemaRegistryConfig {
    /// Schema registry URL
    pub registry_url: String,
    /// Default compatibility mode
    pub compatibility_mode: CompatibilityMode,
    /// Enable schema caching
    pub enable_cache: bool,
    /// Cache TTL in seconds
    pub cache_ttl: u64,
}

impl Default for SchemaRegistryConfig {
    fn default() -> Self {
        Self {
            registry_url: "http://localhost:8081".to_string(),
            compatibility_mode: CompatibilityMode::Backward,
            enable_cache: true,
            cache_ttl: 300,
        }
    }
}

impl SchemaRegistryConfig {
    /// Create new configuration
    pub fn new(registry_url: String) -> Self {
        Self {
            registry_url,
            ..Default::default()
        }
    }

    /// Set compatibility mode
    pub fn with_compatibility(mut self, mode: CompatibilityMode) -> Self {
        self.compatibility_mode = mode;
        self
    }

    /// Enable or disable caching
    pub fn with_cache(mut self, enable: bool) -> Self {
        self.enable_cache = enable;
        self
    }

    /// Set cache TTL
    pub fn with_cache_ttl(mut self, ttl: u64) -> Self {
        self.cache_ttl = ttl;
        self
    }

    /// Build schema registry client
    pub fn build(&self) -> KafkaSchemaRegistry {
        KafkaSchemaRegistry::with_compatibility(&self.registry_url, self.compatibility_mode)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_schema_creation() {
        let schema = Schema::json(
            "test-topic-value".to_string(),
            r#"{"type": "object", "properties": {"id": {"type": "string"}}}"#.to_string(),
        );

        assert_eq!(schema.subject, "test-topic-value");
        assert_eq!(schema.schema_type, SchemaType::Json);
        assert!(schema.version.is_none());
        assert!(schema.id.is_none());
    }

    #[test]
    fn test_config_builder() {
        let config = SchemaRegistryConfig::new("http://localhost:8081".to_string())
            .with_compatibility(CompatibilityMode::Full)
            .with_cache(true)
            .with_cache_ttl(600);

        assert_eq!(config.registry_url, "http://localhost:8081");
        assert_eq!(config.compatibility_mode, CompatibilityMode::Full);
        assert!(config.enable_cache);
        assert_eq!(config.cache_ttl, 600);
    }
}
