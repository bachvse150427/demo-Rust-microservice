//! Schema Registry Service
//!
//! Business logic for schema registry operations.

// External crates
use std::sync::Arc;
use std::time::Instant;

// Crate modules
use crate::application::{models::schema_registry::*, repository::SchemaRegistryRepository};
use crate::infrastructure::{
    dt_to_ts, ensure_correlation_id, generate_uuid_v7_bytes, MetricsRegistry, Result,
};

/// Schema Registry Service
pub struct SchemaRegistryService {
    repository: Arc<SchemaRegistryRepository>,
    metrics: Arc<MetricsRegistry>,
}

impl SchemaRegistryService {
    /// Create new schema registry service
    pub fn new(repository: Arc<SchemaRegistryRepository>, metrics: Arc<MetricsRegistry>) -> Self {
        Self {
            repository,
            metrics,
        }
    }

    /// Register schema
    pub async fn register_schema(
        &self,
        request: RegisterSchemaRequest,
    ) -> Result<RegisterSchemaData> {
        let start = Instant::now();
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            subject = %request.subject,
            schema_type = request.schema_type,
            "Registering schema"
        );

        // Business validation
        request.validate()?;

        // Register schema via repository
        let (schema_id, version) = self.repository.register_schema(&request).await?;

        // Metrics
        self.metrics
            .record_duration("schema_registry.register_schema", start.elapsed());
        self.metrics.increment_counter(
            "schemas_registered_total",
            &[
                ("type", &request.schema_type.to_string()),
                ("subject", &request.subject),
                ("status", "success"),
            ],
        );

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            schema_id = schema_id,
            version = version,
            "✓ Schema registered successfully"
        );

        // Generate UUID v7 for schema_uuid
        let schema_uuid = generate_uuid_v7_bytes();

        // Create timestamp
        let registered_at = Some(dt_to_ts(chrono::Utc::now()));

        Ok(RegisterSchemaData {
            schema_id: schema_id as i32,
            version,
            schema_uuid,
            registered_at,
            schema_info: None,
        })
    }

    /// Get schema
    pub async fn get_schema(&self, request: GetSchemaRequest) -> Result<GetSchemaData> {
        let start = Instant::now();
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            subject = %request.subject,
            "Getting schema"
        );

        // Business validation
        request.validate()?;

        // Get schema via repository
        let schema_info = self.repository.get_schema(&request).await?;

        // Metrics
        self.metrics
            .record_duration("schema_registry.get_schema", start.elapsed());
        self.metrics.increment_counter(
            "schemas_retrieved_total",
            &[("subject", &request.subject), ("status", "success")],
        );

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            schema_id = schema_info.schema_id,
            "✓ Schema retrieved successfully"
        );

        Ok(GetSchemaData {
            schema_info: Some(schema_info.clone()),
            schema: schema_info.schema,
            version: schema_info.version,
            schema_id: schema_info.schema_id,
            schema_type: schema_info.schema_type,
            references: schema_info.references,
            metadata: schema_info.metadata,
            created_at: schema_info.created_at,
            schema_uuid: schema_info.schema_uuid,
        })
    }

    /// List schemas
    pub async fn list_schemas(&self, request: ListSchemasRequest) -> Result<ListSchemasData> {
        let start = Instant::now();
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            "Listing schemas"
        );

        // List schemas via repository
        let schemas = self.repository.list_schemas(&request).await?;

        let total_count = schemas.len() as i32;

        // Metrics
        self.metrics
            .record_duration("schema_registry.list_schemas", start.elapsed());
        self.metrics.increment_counter(
            "schemas_listed_total",
            &[("count", &total_count.to_string()), ("status", "success")],
        );

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            total_count = total_count,
            "✓ Schemas listed successfully"
        );

        Ok(ListSchemasData {
            schemas,
            total_count,
        })
    }

    /// Delete schema
    pub async fn delete_schema(&self, request: DeleteSchemaRequest) -> Result<DeleteSchemaData> {
        let start = Instant::now();
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            subject = %request.subject,
            "Deleting schema"
        );

        // Business validation
        request.validate()?;

        // Delete schema via repository
        self.repository.delete_schema(&request).await?;

        // Metrics
        self.metrics
            .record_duration("schema_registry.delete_schema", start.elapsed());
        self.metrics.increment_counter(
            "schemas_deleted_total",
            &[("subject", &request.subject), ("status", "success")],
        );

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            "✓ Schema deleted successfully"
        );

        // Create timestamp
        let deleted_at = Some(dt_to_ts(chrono::Utc::now()));

        Ok(DeleteSchemaData {
            success: true,
            deleted_at,
        })
    }

    /// Check schema compatibility
    pub async fn check_compatibility(
        &self,
        request: CheckSchemaCompatibilityRequest,
    ) -> Result<CheckSchemaCompatibilityData> {
        let start = Instant::now();
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            subject = %request.subject,
            "Checking schema compatibility"
        );

        // Business validation
        request.validate()?;

        // Check compatibility via repository
        let compatible = self.repository.check_compatibility(&request).await?;

        // Metrics
        self.metrics
            .record_duration("schema_registry.check_compatibility", start.elapsed());
        self.metrics.increment_counter(
            "schema_compatibility_checks_total",
            &[
                ("subject", &request.subject),
                ("compatible", &compatible.to_string()),
                ("status", "success"),
            ],
        );

        // Logging
        tracing::info!(
            correlation_id = ?correlation_id,
            compatible = compatible,
            "✓ Schema compatibility checked successfully"
        );

        Ok(CheckSchemaCompatibilityData {
            compatible,
            errors: vec![],
            compatibility_level: request.compatibility_level,
        })
    }
}
