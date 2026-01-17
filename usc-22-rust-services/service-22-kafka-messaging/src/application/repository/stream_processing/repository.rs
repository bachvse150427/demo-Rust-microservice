//! Stream Processing Repository
//!
//! Data access layer for stream processing operations.
//! Uses ScyllaDB for processor metadata storage.
//!
//! ## UUID v7 Storage
//! All UUID fields (processor_id, etc.) are stored as BLOB (16 bytes) in ScyllaDB
//! for optimal performance. No string conversion at database layer.

use scylla::value::Row;
use std::sync::Arc;

use crate::application::models::stream_processing::*;
use crate::application::repository::{
    collect_rows, decode_protobuf, encode_protobuf, execute_read, execute_write, prepare_statement,
    ColumnValueExt,
};
use crate::generated::usc::kafka::v1 as proto;
use crate::infrastructure::{
    dt_to_ts, uuid_bytes_to_string, Error, ErrorCode, Result, ScyllaDBPool,
};

/// Stream Processing Repository
pub struct StreamProcessingRepository {
    db: Arc<ScyllaDBPool>,
}

impl StreamProcessingRepository {
    /// Create new stream processing repository
    pub fn new(db: Arc<ScyllaDBPool>) -> Self {
        Self { db }
    }

    /// Store processor metadata
    pub async fn store_processor(&self, processor: &StreamProcessorInfo) -> Result<()> {
        // Serialize Protobuf messages
        let parameters_proto = proto::ProcessorParameters {
            parameters: processor.parameters.clone(),
        };
        let parameters_bytes = encode_protobuf(&parameters_proto)?;

        let dependencies_proto = proto::ProcessorDependencies {
            dependencies: processor.dependencies.clone(),
        };
        let dependencies_bytes = encode_protobuf(&dependencies_proto)?;

        let exists = self.get_processor(&processor.processor_id).await?.is_some();

        let session = self.db.session();

        if !exists {
            let insert_prepared = prepare_statement(
                session,
                "INSERT INTO stream_processors
                     (processor_id, processor_name, description, input_topic, output_topic,
                      processor_type, processor_config, owner_service, parameters, parallelism,
                      state_store, dependencies, status, created_at)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, toTimestamp(now()))",
                "stream_processors::insert",
            )
            .await?;

            execute_write(
                session,
                &insert_prepared,
                (
                    processor.processor_id.as_slice(), // BLOB: Vec<u8> as bytes
                    &processor.processor_name,
                    &processor.description,
                    &processor.input_topic,
                    &processor.output_topic,
                    &processor.processor_type,
                    &processor.processor_config,
                    &processor.owner_service,
                    parameters_bytes.as_slice(),
                    processor.parallelism,
                    &processor.state_store,
                    dependencies_bytes.as_slice(),
                    processor.status,
                ),
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::DatabaseError,
                    &format!("Failed to insert processor: {}", e),
                )
            })?;

            return Ok(());
        }

        let update_prepared = prepare_statement(
            session,
            "UPDATE stream_processors SET
                 processor_name = ?, description = ?, input_topic = ?, output_topic = ?,
                 processor_type = ?, processor_config = ?, owner_service = ?,
                 parameters = ?, parallelism = ?, state_store = ?, dependencies = ?,
                 status = ?, updated_at = toTimestamp(now())
                 WHERE processor_id = ?",
            "stream_processors::update",
        )
        .await?;

        execute_write(
            session,
            &update_prepared,
            (
                &processor.processor_name,
                &processor.description,
                &processor.input_topic,
                &processor.output_topic,
                &processor.processor_type,
                &processor.processor_config,
                &processor.owner_service,
                parameters_bytes.as_slice(),
                processor.parallelism,
                &processor.state_store,
                dependencies_bytes.as_slice(),
                processor.status,
                processor.processor_id.as_slice(), // BLOB: Vec<u8> as bytes
            ),
        )
        .await
        .map_err(|e| {
            Error::new(
                ErrorCode::DatabaseError,
                &format!("Failed to update processor: {}", e),
            )
        })?;

        Ok(())
    }

    /// Get processor metadata
    ///
    /// # Arguments
    /// * `processor_id` - UUID v7 as bytes (16 bytes)
    pub async fn get_processor(&self, processor_id: &[u8]) -> Result<Option<StreamProcessorInfo>> {
        let session = self.db.session();

        // Query processor from ScyllaDB - use prepared statement
        let get_prepared = prepare_statement(
            session,
            "SELECT processor_id, processor_name, description, input_topic, output_topic,
                 processor_type, processor_config, owner_service, parameters, parallelism,
                 state_store, dependencies, status, created_at, updated_at
                 FROM stream_processors
                 WHERE processor_id = ?",
            "stream_processors::get",
        )
        .await?;

        let result = execute_read(session, &get_prepared, (processor_id,))
            .await
            .map_err(|e| Error::new(ErrorCode::DatabaseError, &format!("Database error: {}", e)))?;

        let rows = collect_rows(result, "stream_processors::get")?;
        if let Some(row) = rows.first() {
            self.row_to_stream_processor_info(row).map(Some)
        } else {
            Ok(None)
        }
    }

    /// List processors
    pub async fn list_processors(
        &self,
        pattern: Option<&str>,
        owner_service: Option<&str>,
    ) -> Result<Vec<StreamProcessorInfo>> {
        let session = self.db.session();

        // Note: ScyllaDB doesn't support complex WHERE clauses easily
        // We'll fetch all rows and filter in application layer to avoid ALLOW FILTERING
        // Use prepared statements for better performance
        let list_all_prepared = prepare_statement(
            session,
            "SELECT processor_id, processor_name, description, input_topic, output_topic,
                     processor_type, processor_config, owner_service, parameters, parallelism,
                     state_store, dependencies, status, created_at, updated_at
                     FROM stream_processors",
            "stream_processors::list_all",
        )
        .await?;

        let result = execute_read(session, &list_all_prepared, ())
            .await
            .map_err(|e| Error::new(ErrorCode::DatabaseError, &format!("Database error: {}", e)))?;

        // Convert rows and apply filters in application layer
        let mut processors = Vec::new();
        let rows = collect_rows(result, "stream_processors::list")?;
        for row in &rows {
            match self.row_to_stream_processor_info(row) {
                Ok(processor) => {
                    // Apply owner_service filter (avoided ALLOW FILTERING by fetching all)
                    if let Some(owner) = owner_service {
                        if processor.owner_service != owner {
                            continue;
                        }
                    }

                    // Apply pattern filter (ScyllaDB doesn't support LIKE)
                    // Convert processor_id bytes to string for pattern matching
                    if let Some(pattern) = pattern {
                        let processor_id_str = uuid_bytes_to_string(&processor.processor_id);
                        if !processor.processor_name.contains(pattern)
                            && !processor_id_str.contains(pattern)
                        {
                            continue;
                        }
                    }

                    // Apply status filter - Skip stopped processors (Stopped = 2)
                    // Note: ProcessorStatus enum doesn't have "Deleted", using Stopped instead
                    if processor.status == 2 {
                        continue;
                    }

                    processors.push(processor);
                }
                Err(e) => {
                    return Err(Error::new(
                        ErrorCode::InternalError,
                        &format!("Failed to convert processor row: {}", e),
                    ));
                }
            }
        }

        // Sort by processor_name (ScyllaDB doesn't support ORDER BY without clustering key)
        processors.sort_by(|a, b| a.processor_name.cmp(&b.processor_name));

        Ok(processors)
    }

    /// Delete processor metadata
    ///
    /// Soft deletes processor by setting status to 'deleted'.
    ///
    /// # Arguments
    /// * `processor_id` - UUID v7 as bytes (16 bytes)
    pub async fn delete_processor(&self, processor_id: &[u8]) -> Result<()> {
        let session = self.db.session();

        // Soft delete by setting status to Stopped (2) - use prepared statement
        // Note: ProcessorStatus enum doesn't have "Deleted", using Stopped = 2 instead
        let delete_prepared = prepare_statement(
            session,
            "UPDATE stream_processors
                 SET status = ?, updated_at = toTimestamp(now())
                 WHERE processor_id = ?",
            "stream_processors::delete",
        )
        .await?;

        execute_write(session, &delete_prepared, (2i32, processor_id))
            .await
            .map_err(|e| Error::new(ErrorCode::DatabaseError, &format!("Database error: {}", e)))?;

        Ok(())
    }

    /// Convert ScyllaDB row to StreamProcessorInfo (helper function)
    fn row_to_stream_processor_info(&self, row: &Row) -> Result<StreamProcessorInfo> {
        // Extract columns (order: processor_id, processor_name, description, input_topic,
        // output_topic, processor_type, processor_config, owner_service, parameters,
        // parallelism, state_store, dependencies, status, created_at, updated_at)

        // Read processor_id as BLOB (16 bytes UUID v7)
        let processor_id =
            row.columns.first().and_then(|c| c.blob()).ok_or_else(|| {
                Error::new(ErrorCode::InternalError, "Failed to read processor_id")
            })?;

        let processor_name =
            row.columns.get(1).and_then(|c| c.text()).ok_or_else(|| {
                Error::new(ErrorCode::InternalError, "Failed to read processor_name")
            })?;

        // description is String (NOT Option<String>) in proto
        let description = row
            .columns
            .get(2)
            .and_then(|c| c.text())
            .unwrap_or_default();

        let input_topic =
            row.columns.get(3).and_then(|c| c.text()).ok_or_else(|| {
                Error::new(ErrorCode::InternalError, "Failed to read input_topic")
            })?;

        let output_topic = row.columns.get(4).and_then(|c| c.text());

        // processor_type is i32 (NOT Option<String>) in proto
        // 0 = UNSPECIFIED, 1 = FILTER, 2 = MAP, 3 = AGGREGATE, 4 = JOIN
        let processor_type = row.columns.get(5).and_then(|c| c.int()).unwrap_or(0); // Default to UNSPECIFIED

        // processor_config is String (NOT Option<String>) in proto
        let processor_config = row
            .columns
            .get(6)
            .and_then(|c| c.text())
            .unwrap_or_default();

        // owner_service is String (NOT Option<String>) in proto
        let owner_service = row
            .columns
            .get(7)
            .and_then(|c| c.text())
            .unwrap_or_default();

        // Decode Protobuf: ProcessorParameters
        let parameters_bytes = row
            .columns
            .get(8)
            .and_then(|c| c.blob())
            .unwrap_or_default();

        let parameters_proto = if parameters_bytes.is_empty() {
            proto::ProcessorParameters {
                parameters: std::collections::HashMap::new(),
            }
        } else {
            decode_protobuf::<proto::ProcessorParameters>(&parameters_bytes)?
        };
        let parameters = parameters_proto.parameters;

        let parallelism =
            row.columns.get(9).and_then(|c| c.int()).ok_or_else(|| {
                Error::new(ErrorCode::InternalError, "Failed to read parallelism")
            })?;

        // state_store is String (NOT Option<String>) in proto
        let state_store = row
            .columns
            .get(10)
            .and_then(|c| c.text())
            .unwrap_or_default();

        // Decode Protobuf: ProcessorDependencies
        let dependencies_bytes = row
            .columns
            .get(11)
            .and_then(|c| c.blob())
            .unwrap_or_default();

        let dependencies_proto = if dependencies_bytes.is_empty() {
            proto::ProcessorDependencies {
                dependencies: vec![],
            }
        } else {
            decode_protobuf::<proto::ProcessorDependencies>(&dependencies_bytes)?
        };
        let dependencies = dependencies_proto.dependencies;

        // status is i32 (NOT Option<String>) in proto
        // 0 = UNSPECIFIED, 1 = RUNNING, 2 = STOPPED, 3 = FAILED, 4 = PAUSED
        let status = row.columns.get(12).and_then(|c| c.int()).unwrap_or(0); // Default to UNSPECIFIED

        // Extract timestamp and convert to Option<Timestamp>
        let created_at = row
            .columns
            .get(13)
            .and_then(|c| c.timestamp())
            .map(dt_to_ts);

        let updated_at = row
            .columns
            .get(14)
            .and_then(|c| c.timestamp())
            .map(dt_to_ts);

        Ok(StreamProcessorInfo {
            processor_id, // Already Vec<u8> from BLOB
            processor_name,
            description,
            input_topic,
            output_topic: output_topic.unwrap_or_default(),
            processor_type,
            processor_config,
            owner_service,
            parameters,
            parallelism,
            state_store,
            dependencies,
            status,
            created_at,
            updated_at,
        })
    }
}
