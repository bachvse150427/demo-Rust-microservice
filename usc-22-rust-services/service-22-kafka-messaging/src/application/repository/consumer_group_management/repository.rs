//! Consumer Group Management Repository
//!
//! Data access layer for consumer group management operations.
//! Uses ScyllaDB for consumer group metadata and KafkaAdmin for operations.
//!
//! ## UUID v7 Storage
//! All UUID fields (group_id, etc.) are stored as BLOB (16 bytes) in ScyllaDB
//! for optimal performance. No string conversion at database layer.

use chrono::Utc;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::Offset as KafkaOffset;
use rdkafka::TopicPartitionList;
use scylla::value::Row;
use std::sync::Arc;
use std::time::Duration;

use crate::application::models::consumer_group_management::*;
use crate::application::repository::{
    collect_rows, decode_protobuf, encode_protobuf, execute_read, execute_write, prepare_statement,
    ColumnValueExt,
};
use crate::generated::usc::kafka::v1 as proto;
use crate::infrastructure::{
    dt_to_ts, uuid_bytes_to_string, Error, ErrorCode, KafkaAdmin, KafkaConsumer, Result,
    ScyllaDBPool,
};

/// Consumer Group Management Repository
pub struct ConsumerGroupManagementRepository {
    db: Arc<ScyllaDBPool>,
    /// KafkaAdmin for syncing consumer group data from Kafka cluster
    /// Used for: ensure_topic_exists() and future operations (DescribeConsumerGroups, etc.)
    kafka_admin: Arc<KafkaAdmin>,
    /// Kafka brokers string for creating temporary consumers
    brokers: String,
}

impl ConsumerGroupManagementRepository {
    /// Create new consumer group management repository
    pub fn new(db: Arc<ScyllaDBPool>, kafka_admin: Arc<KafkaAdmin>, brokers: String) -> Self {
        Self {
            db,
            kafka_admin,
            brokers,
        }
    }

    /// Store consumer group metadata
    pub async fn store_group_metadata(&self, group: &ConsumerGroupInfo) -> Result<()> {
        let exists = self.get_group_metadata(&group.group_id).await?.is_some();

        let session = self.db.session();

        // Convert domain members (Vec<String>) to Protobuf ConsumerGroupMembers
        // Note: Domain model stores members as Vec<String> (member IDs), but we need full member objects
        // For now, create simple member objects from IDs
        let members_proto = proto::ConsumerGroupMembers {
            members: group
                .members
                .iter()
                .map(|member_id| proto::ConsumerGroupMember {
                    member_id: member_id.clone(),
                    client_id: Vec::new(), // Empty bytes for UUID
                    client_host: String::new(),
                    assignments: vec![],
                })
                .collect(),
        };
        let members_bytes = encode_protobuf(&members_proto)?;

        // Try INSERT for new groups, otherwise UPDATE existing row
        let state_value = group.state;

        if !exists {
            let insert_prepared = prepare_statement(
                session,
                "INSERT INTO consumer_groups
                     (group_id, state, protocol_type, protocol, members, coordinator,
                      description, owner_service, created_at)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, toTimestamp(now()))",
                "consumer_groups::insert",
            )
            .await?;

            execute_write(
                session,
                &insert_prepared,
                (
                    group.group_id.as_slice(), // BLOB: Vec<u8> as bytes
                    state_value,
                    group.protocol_type.as_str(),
                    group.protocol.as_str(),
                    members_bytes.as_slice(),
                    group.coordinator.as_deref(),
                    group.description.as_deref(),
                    group.owner_service.as_deref(),
                ),
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::DatabaseError,
                    &format!("Failed to insert consumer group: {}", e),
                )
            })?;

            return Ok(());
        }

        let update_prepared = prepare_statement(
            session,
                "UPDATE consumer_groups SET
                 state = ?, protocol_type = ?, protocol = ?, members = ?,
                 coordinator = ?, description = ?, owner_service = ?, updated_at = toTimestamp(now())
                 WHERE group_id = ?",
            "consumer_groups::update",
        )
        .await?;

        execute_write(
            session,
            &update_prepared,
            (
                state_value,
                group.protocol_type.as_str(),
                group.protocol.as_str(),
                members_bytes.as_slice(),
                group.coordinator.as_deref(),
                group.description.as_deref(),
                group.owner_service.as_deref(),
                group.group_id.as_slice(), // BLOB: Vec<u8> as bytes
            ),
        )
        .await
        .map_err(|e| {
            Error::new(
                ErrorCode::DatabaseError,
                &format!("Failed to update consumer group: {}", e),
            )
        })?;

        Ok(())
    }

    /// Get consumer group metadata
    ///
    /// # Arguments
    /// * `group_id` - UUID v7 as bytes (16 bytes)
    pub async fn get_group_metadata(&self, group_id: &[u8]) -> Result<Option<ConsumerGroupInfo>> {
        let session = self.db.session();

        // Use prepared statement for better performance (cached by ScyllaDB driver)
        let prepared = prepare_statement(
            session,
            "SELECT group_id, state, protocol_type, protocol, members, coordinator,
                 description, owner_service, created_at, updated_at
                 FROM consumer_groups
                 WHERE group_id = ?",
            "consumer_groups::get",
        )
        .await?;

        let result = execute_read(session, &prepared, (group_id,))
            .await
            .map_err(|e| Error::new(ErrorCode::DatabaseError, &format!("Database error: {}", e)))?;

        let rows = collect_rows(result, "consumer group lookup")?;
        if let Some(row) = rows.first() {
            self.row_to_consumer_group_info(row).map(Some)
        } else {
            Ok(None)
        }
    }

    /// List consumer groups
    pub async fn list_groups(
        &self,
        pattern: Option<&str>,
        owner_service: Option<&str>,
    ) -> Result<Vec<ConsumerGroupInfo>> {
        let session = self.db.session();

        // Note: ScyllaDB doesn't support LIKE easily, so we'll fetch all and filter in application
        // Avoid ALLOW FILTERING by fetching all rows and filtering in application layer
        // For production, consider materialized views for better performance
        let list_all_prepared = prepare_statement(
            session,
            "SELECT group_id, state, protocol_type, protocol, members, coordinator,
                     description, owner_service, created_at, updated_at
                     FROM consumer_groups",
            "consumer_groups::list_all",
        )
        .await?;

        let query = execute_read(session, &list_all_prepared, ())
            .await
            .map_err(|e| Error::new(ErrorCode::DatabaseError, &format!("Database error: {}", e)))?;

        // Convert rows and apply filters in application layer
        let mut groups = Vec::new();
        let rows = collect_rows(query, "consumer groups list")?;
        for row in &rows {
            match self.row_to_consumer_group_info(row) {
                Ok(group) => {
                    // Apply owner_service filter (avoided ALLOW FILTERING by fetching all)
                    if let Some(owner) = owner_service {
                        if group.owner_service.as_deref() != Some(owner) {
                            continue;
                        }
                    }

                    // Apply pattern filter (ScyllaDB doesn't support LIKE)
                    // Convert group_id bytes to string for pattern matching
                    if let Some(pattern) = pattern {
                        let group_id_str = uuid_bytes_to_string(&group.group_id);
                        if !group_id_str.contains(pattern) {
                            continue;
                        }
                    }
                    groups.push(group);
                }
                Err(e) => {
                    return Err(Error::new(
                        ErrorCode::InternalError,
                        &format!("Failed to convert consumer group row: {}", e),
                    ));
                }
            }
        }

        // Sort by group_id (ScyllaDB doesn't support ORDER BY without clustering key)
        groups.sort_by(|a, b| a.group_id.cmp(&b.group_id));

        Ok(groups)
    }

    /// Query committed offsets from Kafka for a consumer group
    ///
    /// Uses a temporary consumer to query committed offsets from Kafka's __consumer_offsets topic.
    /// Returns offsets for all topic-partition pairs that the consumer group has committed.
    ///
    /// # Arguments
    /// * `group_id` - UUID v7 as bytes (16 bytes), converted to string for Kafka consumer group
    pub async fn query_committed_offsets(
        &self,
        group_id: &[u8],
    ) -> Result<Vec<ConsumerGroupOffset>> {
        // Convert group_id bytes to string for Kafka consumer group name
        let group_id_str = uuid_bytes_to_string(group_id);

        // Create temporary consumer with the specified group_id
        let consumer = KafkaConsumer::new(&self.brokers, &group_id_str).map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to create consumer for offset query: {}", e),
            )
        })?;

        let stream_consumer = consumer.as_stream();

        // Fetch cluster metadata to get all topics
        let metadata = stream_consumer
            .fetch_metadata(None, Duration::from_secs(5))
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to fetch metadata for offset query: {}", e),
                )
            })?;

        // Extract topic/partition info before await to avoid Send issues
        let mut topic_partition_list: Vec<(String, i32)> = Vec::new();
        for topic_metadata in metadata.topics() {
            let topic_name = topic_metadata.name().to_string();

            // Skip internal topics
            if topic_name.starts_with("__") {
                continue;
            }

            // Extract partition IDs
            for partition_metadata in topic_metadata.partitions() {
                let partition_id = partition_metadata.id();
                topic_partition_list.push((topic_name.clone(), partition_id));
            }
        }

        let mut offsets = Vec::new();

        // Process each partition
        for (topic_name, partition_id) in topic_partition_list {
            // Try to get committed offset for this partition
            use rdkafka::TopicPartitionList;
            let mut tpl = TopicPartitionList::new();
            tpl.add_partition(&topic_name, partition_id);

            // Assign partition to check if group has offsets for it
            if stream_consumer.assign(&tpl).is_ok() {
                // Get position (committed offset) for this partition
                if let Ok(position_tpl) = stream_consumer.position() {
                    if let Some(tp) = position_tpl.find_partition(&topic_name, partition_id) {
                        if let Some(committed_offset) = tp.offset().to_raw() {
                            // Get high watermark to calculate lag
                            if let Ok((_, high)) = stream_consumer.fetch_watermarks(
                                &topic_name,
                                partition_id,
                                Duration::from_secs(2),
                            ) {
                                let lag = high.saturating_sub(committed_offset);

                                offsets.push(ConsumerGroupOffset {
                                    topic: topic_name.clone(),
                                    partition: partition_id,
                                    offset: committed_offset,
                                    lag,
                                    metadata: String::new(), // Empty string (proto requires non-optional)
                                    committed_at: Some(dt_to_ts(Utc::now())), // Approximate - actual commit time not available
                                });
                            }
                        }
                    }
                }
            }
        }

        Ok(offsets)
    }

    /// Query consumer group members from Kafka
    ///
    /// Queries consumer group members from the database (stored during group registration).
    /// Note: rdkafka AdminClient doesn't have a direct method to describe consumer groups.
    /// Member information is stored in the database when groups are created/updated.
    ///
    /// For real-time member information, this would require:
    /// 1. Using Kafka's native Admin API (DescribeConsumerGroups) - not available in rdkafka
    /// 2. Querying __consumer_offsets topic directly - complex binary format parsing
    /// 3. Using a Kafka management tool/library that wraps the Admin API
    ///
    /// Current implementation: Returns members from database (if available).
    ///
    /// # Arguments
    /// * `group_id` - UUID v7 as bytes (16 bytes)
    pub async fn query_group_members(
        &self,
        group_id: &[u8],
    ) -> Result<Vec<ConsumerGroupMemberInfo>> {
        // Query consumer group from database to get member information
        let group_info = self.get_group_metadata(group_id).await?;

        if let Some(group) = group_info {
            // Convert member IDs from database to ConsumerGroupMember structs
            // Note: Database stores member IDs as Vec<String>, but we need full member info
            // For now, create basic member info from member IDs
            let members: Vec<ConsumerGroupMemberInfo> = group
                .members
                .iter()
                .enumerate()
                .map(|(idx, member_id)| {
                    // Generate client_id as UUID v7 bytes (16 bytes)
                    let client_id_bytes = format!("client-{}", idx).into_bytes();
                    ConsumerGroupMemberInfo {
                        member_id: member_id.clone(),
                        client_id: client_id_bytes,
                        host: String::new(),      // Not available from database
                        topic_partitions: vec![], // Would need to query from Kafka
                        last_heartbeat: group.updated_at, // Use group updated_at as approximation
                        status: group.state,      // Use group state
                    }
                })
                .collect();

            Ok(members)
        } else {
            // Group not found in database, return empty list
            let group_id_str = uuid_bytes_to_string(group_id);
            tracing::debug!(
                group_id = %group_id_str,
                "Consumer group not found in database, returning empty member list"
            );
            Ok(vec![])
        }
    }

    /// Delete consumer group metadata
    ///
    /// Soft deletes consumer group by setting state to 'Dead'.
    /// Note: This only removes metadata from database. Offsets in Kafka
    /// will remain until they expire (based on retention policy).
    ///
    /// # Arguments
    /// * `group_id` - UUID v7 as bytes (16 bytes)
    pub async fn delete_group_metadata(&self, group_id: &[u8]) -> Result<()> {
        let session = self.db.session();

        // Soft delete by setting state to 'Dead'
        // Use prepared statement (cached by ScyllaDB driver)
        let delete_prepared = prepare_statement(
            session,
            "UPDATE consumer_groups
                 SET state = ?, updated_at = toTimestamp(now())
                 WHERE group_id = ?",
            "consumer_groups::delete",
        )
        .await?;

        execute_write(session, &delete_prepared, ("Dead", group_id))
            .await
            .map_err(|e| Error::new(ErrorCode::DatabaseError, &format!("Database error: {}", e)))?;

        Ok(())
    }

    /// Reset consumer group offsets
    ///
    /// Resets offsets for a consumer group to a specific position.
    /// Uses Kafka consumer to commit new offsets.
    ///
    /// # Arguments
    /// * `group_id` - UUID v7 as bytes (16 bytes), converted to string for Kafka
    pub async fn reset_consumer_group_offsets(
        &self,
        group_id: &[u8],
        topic: Option<&str>,
        partition: Option<i32>,
        offset: i64,
    ) -> Result<()> {
        let topic_name = match topic {
            Some(name) if !name.is_empty() => name,
            _ => {
                return Err(Error::new(
                    ErrorCode::InvalidInput,
                    "Topic is required for offset reset",
                ))
            }
        };

        self.ensure_topic_exists(topic_name).await?;

        // Convert group_id bytes to string for Kafka consumer group name
        let group_id_str = uuid_bytes_to_string(group_id);

        // Create consumer with the specified group_id
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .set("group.id", &group_id_str)
            .set("enable.partition.eof", "false")
            .set("session.timeout.ms", "5000")
            .set("enable.auto.commit", "false") // Manual commit for offset reset
            .create()
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create consumer for offset reset: {}", e),
                )
            })?;

        // Build topic partition list
        let mut tpl = TopicPartitionList::new();

        if let Some(partition_id) = partition {
            // Reset specific topic/partition
            tpl.add_partition_offset(topic_name, partition_id, KafkaOffset::Offset(offset))
                .map_err(|e| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!("Failed to add partition to offset list: {}", e),
                    )
                })?;
        } else {
            // Reset all partitions for the topic
            // First, get partition count from metadata
            let metadata = consumer
                .fetch_metadata(Some(topic_name), Duration::from_secs(5))
                .map_err(|e| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!("Failed to fetch metadata: {}", e),
                    )
                })?;

            // Extract partition IDs before await to avoid Send issues
            let partition_ids: Vec<i32> = if let Some(topic_metadata) =
                metadata.topics().iter().find(|t| t.name() == topic_name)
            {
                topic_metadata.partitions().iter().map(|p| p.id()).collect()
            } else {
                vec![]
            };

            // Add all partitions to offset list
            for partition_id in partition_ids {
                // Reset specific topic/partition
                tpl.add_partition_offset(topic_name, partition_id, KafkaOffset::Offset(offset))
                    .map_err(|e| {
                        Error::new(
                            ErrorCode::InternalError,
                            &format!("Failed to add partition to offset list: {}", e),
                        )
                    })?;
            }
        }

        // Commit the new offsets
        consumer
            .commit(&tpl, rdkafka::consumer::CommitMode::Sync)
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to commit offsets: {}", e),
                )
            })?;

        Ok(())
    }

    fn row_to_consumer_group_info(&self, row: &Row) -> Result<ConsumerGroupInfo> {
        // Read group_id as BLOB (16 bytes UUID v7)
        let group_id = row
            .columns
            .first()
            .and_then(|c| c.blob())
            .ok_or_else(|| Error::new(ErrorCode::InternalError, "Missing group_id column"))?;

        // state is stored as INT in database
        let state = row
            .columns
            .get(1)
            .and_then(|c| c.int())
            .ok_or_else(|| Error::new(ErrorCode::InternalError, "Missing state column"))?;

        // protocol_type is required (NOT optional)
        let protocol_type =
            row.columns.get(2).and_then(|c| c.text()).ok_or_else(|| {
                Error::new(ErrorCode::InternalError, "Missing protocol_type column")
            })?;

        // protocol is required (NOT optional)
        let protocol = row
            .columns
            .get(3)
            .and_then(|c| c.text())
            .ok_or_else(|| Error::new(ErrorCode::InternalError, "Missing protocol column"))?;

        let members = match row.columns.get(4).and_then(|c| c.blob()) {
            Some(bytes) => decode_protobuf::<proto::ConsumerGroupMembers>(&bytes)?
                .members
                .into_iter()
                .map(|member| member.member_id)
                .collect(),
            None => Vec::new(),
        };

        let coordinator = row.columns.get(5).and_then(|c| c.text());
        let description = row.columns.get(6).and_then(|c| c.text());
        let owner_service = row.columns.get(7).and_then(|c| c.text());

        // Convert DateTime<Utc> to Timestamp
        let created_at = row.columns.get(8).and_then(|c| c.timestamp()).map(dt_to_ts);

        let updated_at = row.columns.get(9).and_then(|c| c.timestamp()).map(dt_to_ts);

        Ok(ConsumerGroupInfo {
            group_id, // Already Vec<u8> from BLOB
            state,
            protocol_type,
            protocol,
            members,
            coordinator,
            description,
            owner_service,
            created_at,
            updated_at,
        })
    }

    async fn ensure_topic_exists(&self, topic_name: &str) -> Result<()> {
        self.kafka_admin
            .create_topic(topic_name, 1, 1)
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to ensure topic {} exists: {}", topic_name, e),
                )
            })?;

        Ok(())
    }
}
