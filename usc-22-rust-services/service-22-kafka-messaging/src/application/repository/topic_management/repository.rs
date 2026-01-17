//! Topic Management Repository
//!
//! Data access layer for topic management operations.
//! Uses ScyllaDB for topic metadata storage and KafkaAdmin for topic operations.

use scylla::value::Row;
use std::sync::Arc;

use crate::application::models::topic_management::{
    CreateTopicRequest, DeleteTopicRequest, GetTopicInfoRequest, ListTopicsRequest, TopicInfo,
    UpdateTopicConfigRequest,
};
use crate::application::repository::{
    collect_rows, decode_protobuf, encode_protobuf, execute_read, execute_write, prepare_statement,
    ColumnValueExt,
};
use crate::generated::usc::kafka::v1 as proto;
use crate::infrastructure::{
    dt_to_ts, generate_uuid_v7_bytes, Error, ErrorCode, KafkaAdmin, Result, ScyllaDBPool,
};

/// Topic Management Repository
pub struct TopicManagementRepository {
    db: Arc<ScyllaDBPool>,
    kafka_admin: Arc<KafkaAdmin>,
}

impl TopicManagementRepository {
    /// Create new topic management repository
    pub fn new(db: Arc<ScyllaDBPool>, kafka_admin: Arc<KafkaAdmin>) -> Self {
        Self { db, kafka_admin }
    }

    /// Create topic
    pub async fn create_topic(&self, request: &CreateTopicRequest) -> Result<TopicInfo> {
        // Create topic via KafkaAdmin
        self.kafka_admin
            .create_topic(
                &request.topic_name,
                request.partitions,
                request.replication_factor,
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Kafka admin error: {}", e),
                )
            })?;

        // Serialize Protobuf: TopicConfigs
        let configs_proto = proto::TopicConfigs {
            configs: request.configs.clone(),
        };
        let configs_bytes = encode_protobuf(&configs_proto)?;

        // Store topic metadata in ScyllaDB - use prepared statement
        let session = self.db.session();

        let insert_prepared = prepare_statement(
            session,
            "INSERT INTO topic_metadata
                 (topic_name, partitions, replication_factor, configs, description,
                  owner_service, status, created_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, toTimestamp(now()))",
            "topic_metadata::insert",
        )
        .await?;

        execute_write(
            session,
            &insert_prepared,
            (
                &request.topic_name,
                request.partitions,
                request.replication_factor,
                configs_bytes.as_slice(),
                request.description.as_deref(),
                request.owner_service.as_deref(),
                "active",
            ),
        )
        .await
        .map_err(|e| {
            Error::new(
                ErrorCode::DatabaseError,
                &format!("Failed to insert topic: {}", e),
            )
        })?;

        // Get the inserted topic to return
        self.get_topic_info(&GetTopicInfoRequest {
            correlation_id: vec![],
            topic_name: request.topic_name.clone(),
            include_configs: false,
            include_metrics: false,
        })
        .await
    }

    /// Delete topic
    pub async fn delete_topic(&self, request: &DeleteTopicRequest) -> Result<()> {
        // Delete topic via KafkaAdmin
        if request.force {
            self.kafka_admin
                .delete_topic(&request.topic_name)
                .await
                .map_err(|e| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!("Kafka admin error: {}", e),
                    )
                })?;
        }

        // Update status in ScyllaDB - use prepared statement
        let session = self.db.session();

        let delete_prepared = prepare_statement(
            session,
            "UPDATE topic_metadata
                 SET status = ?, updated_at = toTimestamp(now())
                 WHERE topic_name = ?",
            "topic_metadata::delete",
        )
        .await?;

        execute_write(
            session,
            &delete_prepared,
            ("deleted", request.topic_name.as_str()),
        )
        .await
        .map_err(|e| Error::new(ErrorCode::DatabaseError, &format!("Database error: {}", e)))?;

        Ok(())
    }

    /// List topics
    pub async fn list_topics(&self, request: &ListTopicsRequest) -> Result<Vec<TopicInfo>> {
        let session = self.db.session();

        // Note: ScyllaDB doesn't support complex WHERE clauses easily
        // We'll fetch all rows and filter in application layer to avoid ALLOW FILTERING
        // Use prepared statements for better performance
        let list_all_prepared = prepare_statement(
            session,
            "SELECT topic_name, partitions, replication_factor, configs, description,
                     owner_service, status, created_at, updated_at
                     FROM topic_metadata",
            "topic_metadata::list_all",
        )
        .await?;

        let result = execute_read(session, &list_all_prepared, ())
            .await
            .map_err(|e| Error::new(ErrorCode::DatabaseError, &format!("Database error: {}", e)))?;

        let rows = collect_rows(result, "topic_metadata::list")?;
        let mut topics = Vec::new();
        for row in &rows {
            let topic = self.row_to_topic_info(row).map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to convert topic row: {}", e),
                )
            })?;

            // Apply owner_service filter (avoided ALLOW FILTERING by fetching all)
            if let Some(owner_service) = &request.owner_service {
                if topic.owner_service.as_deref() != Some(owner_service.as_str()) {
                    continue;
                }
            }

            if let Some(pattern) = &request.pattern {
                if !topic.topic_name.contains(pattern) {
                    continue;
                }
            }

            if !request.include_internal && topic.topic_name.starts_with("__") {
                continue;
            }

            // status is i32: 0 = UNSPECIFIED, 1 = ACTIVE, 2 = PAUSED, 3 = DELETED
            if topic.status != 1 {
                continue;
            }

            topics.push(topic);
        }

        // Sort by topic_name (ScyllaDB doesn't support ORDER BY without clustering key)
        topics.sort_by(|a, b| a.topic_name.cmp(&b.topic_name));

        Ok(topics)
    }

    /// Get topic info
    pub async fn get_topic_info(&self, request: &GetTopicInfoRequest) -> Result<TopicInfo> {
        let session = self.db.session();

        // Get topic metadata from ScyllaDB - use prepared statement
        let get_prepared = prepare_statement(
            session,
            "SELECT topic_name, partitions, replication_factor, configs, description,
             owner_service, status, created_at, updated_at
             FROM topic_metadata
             WHERE topic_name = ?",
            "topic_metadata::get",
        )
        .await?;

        let result = execute_read(session, &get_prepared, (request.topic_name.as_str(),))
            .await
            .map_err(|e| Error::new(ErrorCode::DatabaseError, &format!("Database error: {}", e)))?;

        let rows = collect_rows(result, "topic_metadata::get")?;
        let row = rows
            .first()
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Topic not found"))?;

        self.row_to_topic_info(row)
    }

    /// Update topic config
    pub async fn update_topic_config(&self, request: &UpdateTopicConfigRequest) -> Result<()> {
        // Serialize Protobuf: TopicConfigs
        let configs_proto = proto::TopicConfigs {
            configs: request.configs.clone(),
        };
        let configs_bytes = encode_protobuf(&configs_proto)?;

        // Update configs in ScyllaDB - use prepared statement
        let session = self.db.session();

        let update_prepared = prepare_statement(
            session,
            "UPDATE topic_metadata
             SET configs = ?, updated_at = toTimestamp(now())
             WHERE topic_name = ?",
            "topic_metadata::update_config",
        )
        .await?;

        execute_write(
            session,
            &update_prepared,
            (configs_bytes.as_slice(), request.topic_name.as_str()),
        )
        .await
        .map_err(|e| Error::new(ErrorCode::DatabaseError, &format!("Database error: {}", e)))?;

        Ok(())
    }

    /// Convert ScyllaDB row to TopicInfo (helper function)
    fn row_to_topic_info(&self, row: &Row) -> Result<TopicInfo> {
        // Extract columns (order: topic_name, partitions, replication_factor, configs,
        // description, owner_service, status, created_at, updated_at)
        let topic_name = row
            .columns
            .first()
            .and_then(|c| c.text())
            .ok_or_else(|| Error::new(ErrorCode::InternalError, "Failed to read topic_name"))?
            .to_string();
        // Handle NULL partitions (use default of 1)
        let partitions = row.columns.get(1).and_then(|c| c.int()).unwrap_or(1);

        // Handle NULL replication_factor (use default of 1)
        let replication_factor = row.columns.get(2).and_then(|c| c.int()).unwrap_or(1);

        // Decode Protobuf: TopicConfigs
        let configs_bytes = row
            .columns
            .get(3)
            .and_then(|c| c.blob())
            .unwrap_or_default();

        let configs_proto = if configs_bytes.is_empty() {
            proto::TopicConfigs {
                configs: std::collections::HashMap::new(),
            }
        } else {
            decode_protobuf::<proto::TopicConfigs>(&configs_bytes)?
        };
        let configs = configs_proto.configs;

        let description = row
            .columns
            .get(4)
            .and_then(|c| c.text())
            .map(|s| s.to_string());

        let owner_service = row
            .columns
            .get(5)
            .and_then(|c| c.text())
            .map(|s| s.to_string());

        // status is i32: 0 = UNSPECIFIED, 1 = ACTIVE, 2 = PAUSED, 3 = DELETED
        let status = row.columns.get(6).and_then(|c| c.int()).unwrap_or(0); // Default to UNSPECIFIED

        // Extract timestamp and convert to Option<Timestamp>
        let created_at = row.columns.get(7).and_then(|c| c.timestamp()).map(dt_to_ts);

        let updated_at = row.columns.get(8).and_then(|c| c.timestamp()).map(dt_to_ts);

        Ok(TopicInfo {
            topic_id: generate_uuid_v7_bytes(), // UUID v7 - generate new for legacy data
            topic_name,
            partitions,
            replication_factor,
            configs,
            description,
            owner_service,
            status,
            created_at,
            updated_at,
        })
    }
}
