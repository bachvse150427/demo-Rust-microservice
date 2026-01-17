//! Schema Registry Repository
//!
//! Data access layer for schema registry operations.
//! Uses ScyllaDB for schema metadata storage and Schema Registry client for schema operations.

use chrono::Utc;
use scylla::value::Row;
use std::collections::HashMap;
use std::sync::Arc;

use crate::application::models::schema_registry::{
    CheckSchemaCompatibilityRequest, DeleteSchemaRequest, GetSchemaRequest, ListSchemasRequest,
    RegisterSchemaRequest, SchemaInfo,
};
use crate::application::repository::{
    collect_rows, collect_typed_rows, decode_protobuf, encode_protobuf, execute_read,
    execute_write, prepare_statement, ColumnValueExt,
};
use crate::generated::usc::kafka::v1 as proto;
use crate::infrastructure::{
    dt_to_ts, generate_uuid_v7_bytes, Error, ErrorCode, Result, SchemaRegistry, ScyllaDBPool,
};

/// Schema Registry Repository
pub struct SchemaRegistryRepository {
    db: Arc<ScyllaDBPool>,
    schema_registry: Arc<dyn SchemaRegistry>,
}

impl SchemaRegistryRepository {
    /// Create new schema registry repository
    pub fn new(db: Arc<ScyllaDBPool>, schema_registry: Arc<dyn SchemaRegistry>) -> Self {
        Self {
            db,
            schema_registry,
        }
    }

    /// Get max version for a subject (helper function)
    async fn get_max_version_for_subject(&self, subject: &str) -> Result<i32> {
        let session = self.db.session();
        let prepared = prepare_statement(
            session,
            "SELECT MAX(version) as max_version FROM schema_registry WHERE subject = ?",
            "schema_registry::max_version",
        )
        .await?;

        let result = execute_read(session, &prepared, (subject,))
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::DatabaseError,
                    &format!("Failed to query max version: {}", e),
                )
            })?;

        let rows = collect_typed_rows::<(Option<i32>,)>(result, "schema_registry::max_version")?;
        Ok(rows.first().and_then(|(value,)| *value).unwrap_or(0))
    }

    /// Register schema
    pub async fn register_schema(&self, request: &RegisterSchemaRequest) -> Result<(u32, i32)> {
        // Validate request
        request.validate()?;

        // Create Schema struct for registry
        use crate::infrastructure::kafka::schema_registry::{Schema, SchemaType};
        let schema_type = match request.schema_type {
            0 => SchemaType::Avro,
            1 => SchemaType::Protobuf,
            _ => SchemaType::Json,
        };
        let schema = Schema::new(request.subject.clone(), request.schema.clone(), schema_type);

        // Register schema in Schema Registry
        let schema_id = self
            .schema_registry
            .register_schema(&schema)
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Schema registry error: {}", e),
                )
            })?;

        // Serialize Protobuf messages for storage
        let refs_proto = proto::SchemaReferences {
            references: request.references.clone(),
        };
        let refs_bytes = encode_protobuf(&refs_proto)?;

        let metadata_proto = proto::SchemaMetadata {
            metadata: request.metadata.clone(),
        };
        let metadata_bytes = encode_protobuf(&metadata_proto)?;

        // Get max version for subject (replaces trigger logic)
        let max_version = self.get_max_version_for_subject(&request.subject).await?;
        let next_version = max_version + 1;

        let session = self.db.session();
        // Use server-side timestamps in CQL to avoid type mismatches

        // Always INSERT new version (ScyllaDB PRIMARY KEY = subject + version)
        // schema_id MUST be set for every row (never NULL)
        let insert_prepared = prepare_statement(
            session,
            "INSERT INTO schema_registry
                 (subject, version, schema_id, \"schema\", schema_type, refs, description,
                  owner_service, metadata, compatibility_level, status, created_at, updated_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, toTimestamp(now()), toTimestamp(now()))",
            "schema_registry::insert",
        )
        .await?;

        // Convert i32 to string for database storage
        let schema_type_str = match request.schema_type {
            0 => "AVRO",
            1 => "PROTOBUF",
            _ => "JSON",
        };

        let compatibility_level_str = match request.compatibility_level {
            0 => "BACKWARD",
            1 => "FORWARD",
            2 => "FULL",
            _ => "NONE",
        };

        execute_write(
            session,
            &insert_prepared,
            (
                &request.subject,
                next_version,
                schema_id as i32, // Always set schema_id (never NULL)
                &request.schema,
                schema_type_str,
                refs_bytes.as_slice(),
                &request.description,
                &request.owner_service,
                metadata_bytes.as_slice(),
                compatibility_level_str,
                "active",
            ),
        )
        .await
        .map_err(|e| {
            Error::new(
                ErrorCode::DatabaseError,
                &format!("Failed to insert schema: {}", e),
            )
        })?;

        Ok((schema_id, next_version))
    }

    /// Get schema
    pub async fn get_schema(&self, request: &GetSchemaRequest) -> Result<SchemaInfo> {
        // Validate request
        request.validate()?;

        let session = self.db.session();

        // If schema_id is provided (non-zero), get schema by ID
        if request.schema_id != 0 {
            // Get schema from Schema Registry by ID
            let _schema = self
                .schema_registry
                .get_schema_by_id(request.schema_id as u32)
                .await
                .map_err(|e| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!("Schema registry error: {}", e),
                    )
                })?;

            // Get schema metadata from ScyllaDB by schema_id
            // Note: Avoids ALLOW FILTERING by fetching all rows and filtering in application layer.
            // For production with large datasets, consider creating a secondary index on schema_id.
            let get_all_prepared = prepare_statement(
                session,
                "SELECT subject, version, schema_id, \"schema\", schema_type, refs,
                     description, owner_service, metadata, compatibility_level, status,
                     created_at, updated_at
                 FROM schema_registry",
                "schema_registry::get_by_schema_id",
            )
            .await?;

            let result = execute_read(session, &get_all_prepared, ())
                .await
                .map_err(|e| {
                    Error::new(ErrorCode::DatabaseError, &format!("Database error: {}", e))
                })?;

            let rows = collect_rows(result, "schema_registry::get_by_schema_id")?;

            // Filter by schema_id in application layer and get latest version
            let row = rows
                .iter()
                .filter_map(|row| {
                    // Check if schema_id matches
                    let row_schema_id = row.columns.get(2).and_then(|c| c.int())?;
                    if row_schema_id != request.schema_id {
                        return None;
                    }

                    // Get version for sorting
                    row.columns
                        .get(1)
                        .and_then(|c| c.int())
                        .map(|version| (version, row))
                })
                .max_by_key(|(version, _)| *version)
                .map(|(_, row)| row)
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "Schema not found"))?;

            return self.row_to_schema_info(row);
        }

        // Otherwise, get schema by subject (and optionally version)
        // Get schema from Schema Registry
        let schema_version = if request.version != 0 {
            Some(request.version as u32)
        } else {
            None
        };
        let schema_result = self
            .schema_registry
            .get_schema(&request.subject, schema_version)
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Schema registry error: {}", e),
                )
            })?;
        let _schema = schema_result.schema;
        let _version = schema_result.version.unwrap_or(1);

        // Get schema metadata from ScyllaDB - use prepared statements
        let result = if request.version == 0 {
            // Get latest version when version is 0
            let get_by_subject_prepared = prepare_statement(
                session,
                "SELECT subject, version, schema_id, \"schema\", schema_type, refs,
                     description, owner_service, metadata, compatibility_level, status,
                     created_at, updated_at
                     FROM schema_registry
                     WHERE subject = ?",
                "schema_registry::get_by_subject",
            )
            .await?;

            execute_read(
                session,
                &get_by_subject_prepared,
                (request.subject.as_str(),),
            )
            .await
        } else {
            // Get specific version
            let version = request.version;
            let get_by_subject_version_prepared = prepare_statement(
                session,
                "SELECT subject, version, schema_id, \"schema\", schema_type, refs,
                     description, owner_service, metadata, compatibility_level, status,
                     created_at, updated_at
                     FROM schema_registry
                     WHERE subject = ? AND version = ?",
                "schema_registry::get_by_subject_version",
            )
            .await?;

            execute_read(
                session,
                &get_by_subject_version_prepared,
                (request.subject.as_str(), version),
            )
            .await
        }
        .map_err(|e| Error::new(ErrorCode::DatabaseError, &format!("Database error: {}", e)))?;

        // If version is 0, find row with highest version
        let rows = collect_rows(result, "schema_registry::get_by_subject")?;
        if request.version == 0 {
            let row = rows
                .iter()
                .filter_map(|row| {
                    row.columns
                        .get(1)
                        .and_then(|c| c.int())
                        .map(|version| (version, row))
                })
                .max_by_key(|(version, _)| *version)
                .map(|(_, row)| row)
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "Schema not found"))?;
            return self.row_to_schema_info(row);
        }

        let row = rows
            .first()
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Schema not found"))?;
        self.row_to_schema_info(row)
    }

    /// List schemas
    pub async fn list_schemas(&self, request: &ListSchemasRequest) -> Result<Vec<SchemaInfo>> {
        let session = self.db.session();

        // Note: ScyllaDB doesn't support complex WHERE clauses with multiple filters easily
        // We'll fetch all rows and filter in application layer to avoid ALLOW FILTERING
        // For production with large datasets, consider using materialized views for better performance

        // Store filters for later filtering
        let pattern = &request.pattern;
        let owner_service_filter = &request.owner_service;
        let schema_type_filter = request.schema_type;
        let include_deleted = request.include_deleted;

        // Always fetch all rows and filter in application layer to avoid ALLOW FILTERING
        // This is faster than ALLOW FILTERING for most use cases
        let list_all_prepared = prepare_statement(
            session,
            "SELECT subject, version, schema_id, \"schema\", schema_type, refs,
                     description, owner_service, metadata, compatibility_level, status,
                     created_at, updated_at
                     FROM schema_registry",
            "schema_registry::list_all",
        )
        .await?;

        let query = execute_read(session, &list_all_prepared, ())
            .await
            .map_err(|e| Error::new(ErrorCode::DatabaseError, &format!("Database error: {}", e)))?;

        // Convert rows to SchemaInfo and apply filters
        let mut schemas = Vec::new();
        let rows = collect_rows(query, "schema_registry::list")?;
        for row in &rows {
            match self.row_to_schema_info(row) {
                Ok(schema) => {
                    // Apply pattern filter in application layer (ScyllaDB doesn't support LIKE)
                    if !pattern.is_empty() && !schema.subject.contains(pattern) {
                        continue;
                    }
                    // Apply owner_service filter
                    if !owner_service_filter.is_empty()
                        && schema.owner_service != *owner_service_filter
                    {
                        continue;
                    }
                    // Apply schema_type filter
                    if schema_type_filter != 0 && schema.schema_type != schema_type_filter {
                        continue;
                    }
                    // Apply deleted filter
                    if !include_deleted && (schema.status == 1 || schema.status == 2) {
                        // 1 = deleted, 2 = deleted_permanent
                        continue;
                    }
                    schemas.push(schema);
                }
                Err(e) => {
                    return Err(Error::new(
                        ErrorCode::InternalError,
                        &format!("Failed to convert schema row: {}", e),
                    ));
                }
            }
        }

        // Sort by subject, version DESC (application-level sorting)
        schemas.sort_by(|a, b| {
            a.subject
                .cmp(&b.subject)
                .then_with(|| b.version.cmp(&a.version))
        });

        Ok(schemas)
    }

    /// Delete schema
    pub async fn delete_schema(&self, request: &DeleteSchemaRequest) -> Result<()> {
        // Validate request
        request.validate()?;

        let session = self.db.session();
        let status = if request.permanent {
            "deleted_permanent"
        } else {
            "deleted"
        };

        if request.version != 0 {
            // Delete specific version - use server-side timestamp
            let delete_version_prepared = prepare_statement(
                session,
                "UPDATE schema_registry
                     SET status = ?, updated_at = toTimestamp(now())
                     WHERE subject = ? AND \"version\" = ?",
                "schema_registry::delete_version",
            )
            .await?;

            execute_write(
                session,
                &delete_version_prepared,
                (status, request.subject.as_str(), request.version),
            )
            .await
            .map_err(|e| Error::new(ErrorCode::DatabaseError, &format!("Database error: {}", e)))?;
        } else {
            // Delete all versions for subject
            let get_versions_prepared = prepare_statement(
                session,
                "SELECT \"version\" FROM schema_registry WHERE subject = ?",
                "schema_registry::get_versions",
            )
            .await?;

            let result = session
                .execute_unpaged(&get_versions_prepared, (request.subject.as_str(),))
                .await
                .map_err(|e| {
                    Error::new(ErrorCode::DatabaseError, &format!("Database error: {}", e))
                })?;

            let rows = collect_rows(result, "schema_registry::delete_versions")?;

            // Delete each version with server-side timestamp
            let delete_version_prepared = prepare_statement(
                session,
                "UPDATE schema_registry
                     SET status = ?, updated_at = toTimestamp(now())
                     WHERE subject = ? AND \"version\" = ?",
                "schema_registry::delete_version",
            )
            .await?;

            for row in &rows {
                if let Some(version) = row.columns.first().and_then(|c| c.int()) {
                    execute_write(
                        session,
                        &delete_version_prepared,
                        (status, request.subject.as_str(), version),
                    )
                    .await
                    .map_err(|e| {
                        Error::new(ErrorCode::DatabaseError, &format!("Database error: {}", e))
                    })?;
                }
            }
        }

        Ok(())
    }

    /// Check schema compatibility
    pub async fn check_compatibility(
        &self,
        request: &CheckSchemaCompatibilityRequest,
    ) -> Result<bool> {
        // Validate request
        request.validate()?;

        // Create Schema struct for compatibility check
        use crate::infrastructure::kafka::schema_registry::{Schema, SchemaType};
        let schema_type = match request.schema_type {
            0 => SchemaType::Avro,
            1 => SchemaType::Protobuf,
            _ => SchemaType::Json,
        };
        let schema = Schema::new(request.subject.clone(), request.schema.clone(), schema_type);

        // Check compatibility via Schema Registry API
        let compat_result = self
            .schema_registry
            .check_compatibility(&schema, None)
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Schema registry error: {}", e),
                )
            })?;

        Ok(compat_result.is_compatible)
    }

    /// Convert ScyllaDB row to SchemaInfo (helper function)
    fn row_to_schema_info(&self, row: &Row) -> Result<SchemaInfo> {
        // Extract columns (order: subject, version, schema_id, schema, schema_type, refs,
        // description, owner_service, metadata, compatibility_level, status, created_at, updated_at)
        let subject = row
            .columns
            .first()
            .and_then(|c| c.text())
            .ok_or_else(|| Error::new(ErrorCode::InternalError, "Failed to read subject"))?;

        let version = row
            .columns
            .get(1)
            .and_then(|c| c.int())
            .ok_or_else(|| Error::new(ErrorCode::InternalError, "Failed to read version"))?;

        // schema_id can be NULL for legacy/duplicate schemas, default to -1 for compatibility
        let schema_id = row.columns.get(2).and_then(|c| c.int()).unwrap_or(-1);

        let schema = row
            .columns
            .get(3)
            .and_then(|c| c.text())
            .ok_or_else(|| Error::new(ErrorCode::InternalError, "Failed to read schema"))?;

        let schema_type_str =
            row.columns.get(4).and_then(|c| c.text()).ok_or_else(|| {
                Error::new(ErrorCode::InternalError, "Failed to read schema_type")
            })?;

        // Convert string to i32 enum value
        let schema_type = match schema_type_str.as_str() {
            "AVRO" => 0,
            "PROTOBUF" => 1,
            "JSON" => 2,
            _ => 0,
        };

        let refs_bytes = row
            .columns
            .get(5)
            .and_then(|c| c.blob())
            .unwrap_or_default();

        let refs_proto = if refs_bytes.is_empty() {
            proto::SchemaReferences { references: vec![] }
        } else {
            decode_protobuf::<proto::SchemaReferences>(&refs_bytes)?
        };
        let references = refs_proto.references;

        let description = row
            .columns
            .get(6)
            .and_then(|c| c.text())
            .unwrap_or_default();

        let owner_service = row
            .columns
            .get(7)
            .and_then(|c| c.text())
            .unwrap_or_default();

        // Decode Protobuf: SchemaMetadata
        let metadata_bytes = row
            .columns
            .get(8)
            .and_then(|c| c.blob())
            .unwrap_or_default();

        let metadata_proto = if metadata_bytes.is_empty() {
            proto::SchemaMetadata {
                metadata: HashMap::new(),
            }
        } else {
            decode_protobuf::<proto::SchemaMetadata>(&metadata_bytes)?
        };
        let metadata = metadata_proto.metadata;

        let compatibility_level_str = row
            .columns
            .get(9)
            .and_then(|c| c.text())
            .unwrap_or_default();

        // Convert string to i32 enum value
        let compatibility_level = match compatibility_level_str.as_str() {
            "BACKWARD" => 0,
            "FORWARD" => 1,
            "FULL" => 2,
            "NONE" => 3,
            _ => 3,
        };

        let status_str = row
            .columns
            .get(10)
            .and_then(|c| c.text())
            .unwrap_or_default();

        // Convert string to i32 enum value
        let status = match status_str.as_str() {
            "active" => 0,
            "deleted" => 1,
            "deleted_permanent" => 2,
            _ => 0,
        };

        let created_at_dt = row
            .columns
            .get(11)
            .and_then(|c| c.timestamp())
            .unwrap_or_else(Utc::now);

        let created_at = Some(dt_to_ts(created_at_dt));

        let updated_at = row
            .columns
            .get(12)
            .and_then(|c| c.timestamp())
            .map(dt_to_ts);

        // Generate UUID v7 for schema_uuid (16 bytes)
        let schema_uuid = generate_uuid_v7_bytes();

        Ok(SchemaInfo {
            schema_id,
            subject,
            version,
            schema,
            schema_type,
            references,
            description,
            owner_service,
            metadata,
            compatibility_level,
            status,
            created_at,
            updated_at,
            schema_uuid,
        })
    }
}
