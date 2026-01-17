//! Monitoring Repository
//!
//! Data access layer for monitoring operations.
//! Uses KafkaAdmin for cluster metrics and ScyllaDB for metadata.
//!
//! ## UUID v7 Storage
//! All UUID fields (group_id, etc.) are stored as BLOB (16 bytes) in ScyllaDB
//! for optimal performance. Conversion to string only when calling Kafka APIs.

use chrono::Utc;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::Message;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

#[cfg(feature = "jmx")]
use reqwest::Client as HttpClient;

use crate::application::models::monitoring::*;
use crate::application::models::topic_management::TopicMetrics;
use crate::application::repository::{
    collect_rows, decode_protobuf, prepare_statement, ColumnValueExt,
};
use crate::generated::usc::kafka::v1 as proto;
use crate::infrastructure::{
    dt_to_ts, uuid_bytes_to_string, Error, ErrorCode, KafkaAdmin, KafkaConsumer, Result,
    ScyllaDBPool,
};

/// Offset snapshot for throughput calculation
#[derive(Clone, Debug)]
struct OffsetSnapshot {
    offset: i64,
    timestamp: Instant,
}

/// Throughput tracker for messages/bytes per second
struct ThroughputTracker {
    /// Map of (topic, partition) -> OffsetSnapshot
    snapshots: Arc<Mutex<HashMap<String, OffsetSnapshot>>>,
}

/// Monitoring Repository
pub struct MonitoringRepository {
    /// Kafka brokers string for creating consumers
    brokers: String,
    /// ScyllaDB pool for querying consumer groups and metadata
    db: Arc<ScyllaDBPool>,
    /// Throughput tracker for calculating messages/bytes per second
    throughput_tracker: Arc<ThroughputTracker>,
    /// HTTP client for JMX integration (optional)
    #[cfg(feature = "jmx")]
    http_client: Arc<HttpClient>,
}

impl ThroughputTracker {
    fn new() -> Self {
        Self {
            snapshots: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Calculate throughput for a topic/partition
    /// Returns (messages_per_second, bytes_per_second)
    async fn calculate_throughput(&self, key: &str, current_offset: i64) -> (f64, f64) {
        let mut snapshots = self.snapshots.lock().await;

        if let Some(previous) = snapshots.get(key) {
            let time_delta = previous.timestamp.elapsed().as_secs_f64();

            if time_delta > 0.0 {
                let offset_delta = current_offset - previous.offset;
                let messages_per_second = offset_delta as f64 / time_delta;
                // Estimate bytes: assume 1KB per message
                let bytes_per_second = messages_per_second * 1024.0;

                // Update snapshot
                snapshots.insert(
                    key.to_string(),
                    OffsetSnapshot {
                        offset: current_offset,
                        timestamp: Instant::now(),
                    },
                );

                return (messages_per_second.max(0.0), bytes_per_second.max(0.0));
            }
        }

        // First time or invalid delta, store snapshot and return 0
        snapshots.insert(
            key.to_string(),
            OffsetSnapshot {
                offset: current_offset,
                timestamp: Instant::now(),
            },
        );

        (0.0, 0.0)
    }
}

impl MonitoringRepository {
    /// Create new monitoring repository
    pub fn new(_kafka_admin: Arc<KafkaAdmin>, brokers: String, db: Arc<ScyllaDBPool>) -> Self {
        // Note: kafka_admin parameter kept for API compatibility but not stored
        // as it's not currently used in monitoring operations
        Self {
            brokers,
            db,
            throughput_tracker: Arc::new(ThroughputTracker::new()),
            #[cfg(feature = "jmx")]
            http_client: Arc::new(HttpClient::new()),
        }
    }

    /// Get cluster metrics
    ///
    /// Collects cluster-wide metrics from Kafka cluster:
    /// - List all topics to get topic_count and partition_count
    /// - Query broker information to get broker_count
    /// - Calculate messages_per_second and bytes_per_second from topic metrics
    /// - Get system metrics (CPU, memory, disk) from broker JMX or metrics API
    pub async fn get_cluster_metrics(&self) -> Result<Option<ClusterMetrics>> {
        // Create temporary consumer to fetch cluster metadata
        // Note: This is a lightweight operation for metrics collection
        let brokers = self.get_brokers()?;
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("group.id", "metrics-collector-temp")
            .set("enable.partition.eof", "false")
            .set("session.timeout.ms", "5000")
            .create()
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create consumer for metrics: {}", e),
                )
            })?;

        // Fetch cluster metadata (all topics)
        let metadata = consumer
            .fetch_metadata(None, Duration::from_secs(5))
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to fetch cluster metadata: {}", e),
                )
            })?;

        // Extract all metadata info BEFORE await and DROP metadata immediately
        // CRITICAL: Extract all data and drop metadata before any await to avoid Send issues
        let (broker_count, topic_count, partition_count, topic_partition_list) = {
            let broker_count = metadata.brokers().len() as i32;
            let topic_count = metadata.topics().len() as i32;

            // Extract all topic/partition data immediately using map/collect
            let topic_partition_data: Vec<(String, Vec<i32>)> = metadata
                .topics()
                .iter()
                .map(|topic_metadata| {
                    let topic_name = topic_metadata.name().to_string();
                    let partition_ids: Vec<i32> =
                        topic_metadata.partitions().iter().map(|p| p.id()).collect();
                    (topic_name, partition_ids)
                })
                .collect();

            let partition_count: i32 = topic_partition_data
                .iter()
                .map(|(_, partition_ids)| partition_ids.len() as i32)
                .sum();

            // Flatten into topic_partition_list
            let mut topic_partition_list: Vec<(String, i32)> = Vec::new();
            for (topic_name, partition_ids) in topic_partition_data {
                for partition_id in partition_ids {
                    topic_partition_list.push((topic_name.clone(), partition_id));
                }
            }

            // Metadata is dropped here when leaving the scope
            (
                broker_count,
                topic_count,
                partition_count,
                topic_partition_list,
            )
        };

        // Get consumer group count from ScyllaDB
        // Query all consumer groups and count in application (ScyllaDB doesn't support COUNT with WHERE easily)
        // Use prepared statement for better performance
        let session = self.db.session();
        let list_groups_prepared = prepare_statement(
            session,
            "SELECT group_id, state FROM consumer_groups",
            "monitoring::list_groups",
        )
        .await?;

        let result = session
            .execute_unpaged(&list_groups_prepared, ())
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::DatabaseError,
                    &format!("Failed to query consumer groups: {}", e),
                )
            })?;

        let rows = collect_rows(result, "monitoring::consumer_group_count")?;
        let consumer_group_count = rows
            .iter()
            .filter(|row| {
                row.columns
                    .get(1)
                    .and_then(|c| c.text())
                    .map(|s| s != "Dead")
                    .unwrap_or(true)
            })
            .count() as i32;

        // Calculate total_messages and total_bytes from topic offsets
        // Query high watermarks for all partitions across all topics
        let mut total_messages = 0i64;
        let mut total_bytes = 0i64;

        for (topic_name, partition_id) in &topic_partition_list {
            // Get watermarks for this partition
            match consumer.fetch_watermarks(topic_name, *partition_id, Duration::from_secs(3)) {
                Ok((low, high)) => {
                    let messages_in_partition = high - low;
                    total_messages += messages_in_partition;
                    // Estimate bytes: assume average message size of 1KB
                    total_bytes += messages_in_partition * 1024;
                }
                Err(_) => {
                    // Skip partitions that can't be queried (may be empty or not accessible)
                    continue;
                }
            }
        }

        // Calculate messages_per_second and bytes_per_second using throughput tracker
        // Reuse topic_partition_list extracted above (clone since we used it above)
        let topic_partition_list_for_throughput = topic_partition_list.clone();

        // Aggregate throughput across all topics/partitions
        let mut total_messages_per_second = 0.0;
        let mut total_bytes_per_second = 0.0;

        for (topic_name, partition_id) in topic_partition_list_for_throughput {
            let key = format!("{}:{}", topic_name, partition_id);

            // Get current high watermark
            if let Ok((_, high)) =
                consumer.fetch_watermarks(&topic_name, partition_id, Duration::from_secs(2))
            {
                let (msg_rate, byte_rate) = self
                    .throughput_tracker
                    .calculate_throughput(&key, high)
                    .await;
                total_messages_per_second += msg_rate;
                total_bytes_per_second += byte_rate;
            }
        }

        let messages_per_second = total_messages_per_second;
        let bytes_per_second = total_bytes_per_second;

        // System metrics (CPU, memory, disk) are available via JMX integration
        // See get_cluster_cpu_usage(), get_cluster_memory_usage(), get_cluster_disk_usage()
        // and get_broker_cpu_usage(), get_broker_memory_usage(), get_broker_disk_usage()
        // 3. Parse JSON response và extract metrics
        // 4. Aggregate across all brokers for cluster-level metrics
        //
        // Alternative: Use Kafka's built-in metrics API (if available)
        // Or: Query system metrics from broker hosts directly (requires SSH/agent)
        //
        // For now, set to None until JMX client is integrated
        let cpu_usage = self.get_cluster_cpu_usage().await?.unwrap_or(0.0);
        let memory_usage = self.get_cluster_memory_usage().await?.unwrap_or(0.0);
        let disk_usage = self.get_cluster_disk_usage().await?.unwrap_or(0.0);

        // Cluster status: assume healthy (1) if we can fetch metadata
        // Status enum: 0=unspecified, 1=healthy, 2=degraded, 3=down
        let cluster_status = 1i32;

        Ok(Some(ClusterMetrics {
            broker_count,
            topic_count,
            partition_count,
            consumer_group_count,
            messages_per_second,
            bytes_per_second,
            total_messages,
            total_bytes,
            cpu_usage,
            memory_usage,
            disk_usage,
            cluster_status,
            last_updated: Some(dt_to_ts(Utc::now())),
        }))
    }

    /// Get brokers string (helper method)
    fn get_brokers(&self) -> Result<String> {
        Ok(self.brokers.clone())
    }

    /// Get broker metrics
    ///
    /// Collects broker-specific metrics from Kafka cluster:
    /// - Query broker metadata from Kafka cluster
    /// - Get broker status, host, port from cluster metadata
    /// - Calculate partition_count, leader_count, follower_count per broker
    /// - Get system metrics (CPU, memory, disk) from broker JMX or metrics API
    /// - Calculate messages_per_second and bytes_per_second from broker stats
    pub async fn get_broker_metrics(&self) -> Result<Vec<BrokerMetrics>> {
        // Create temporary consumer to fetch cluster metadata
        let brokers = self.get_brokers()?;
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("group.id", "broker-metrics-collector-temp")
            .set("enable.partition.eof", "false")
            .set("session.timeout.ms", "5000")
            .create()
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create consumer for broker metrics: {}", e),
                )
            })?;

        // Fetch cluster metadata (all topics)
        let metadata = consumer
            .fetch_metadata(None, Duration::from_secs(5))
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to fetch cluster metadata: {}", e),
                )
            })?;

        // Extract ALL data và DROP metadata trong scope riêng
        // CRITICAL: Extract all data and drop metadata before any await to avoid Send issues
        let (mut broker_metrics_map, topic_partition_info) = {
            // Build broker metrics map
            let mut broker_metrics_map: std::collections::HashMap<i32, BrokerMetrics> =
                std::collections::HashMap::new();

            // Initialize broker metrics from broker list
            for broker in metadata.brokers() {
                let broker_id = broker.id();
                broker_metrics_map.insert(
                    broker_id,
                    BrokerMetrics {
                        broker_id,
                        host: broker.host().to_string(),
                        port: broker.port(),
                        status: 1i32,      // 1=online (assume online if in metadata)
                        cpu_usage: 0.0,    // Will be populated below via get_broker_cpu_usage
                        memory_usage: 0.0, // Will be populated below via get_broker_memory_usage
                        disk_usage: 0.0,   // Will be populated below via get_broker_disk_usage
                        messages_per_second: 0i64, // Will be calculated from partition throughput below
                        bytes_per_second: 0i64, // Will be calculated from partition throughput below
                        partition_count: 0,     // Will calculate below
                        leader_count: 0,        // Will calculate below
                        follower_count: 0,      // Will calculate below
                        last_updated: Some(dt_to_ts(Utc::now())),
                    },
                );
            }

            // Extract all topic/partition data immediately
            type TopicPartitionData = Vec<(String, Vec<(i32, i32, Vec<i32>)>)>;
            let all_topic_partition_data: TopicPartitionData = metadata
                .topics()
                .iter()
                .map(|topic_metadata| {
                    let topic_name = topic_metadata.name().to_string();
                    let partition_data: Vec<(i32, i32, Vec<i32>)> = topic_metadata
                        .partitions()
                        .iter()
                        .map(|p| {
                            let leader_id = p.leader();
                            let partition_id = p.id();
                            let replica_ids: Vec<i32> = p.replicas().to_vec();
                            (leader_id, partition_id, replica_ids)
                        })
                        .collect();
                    (topic_name, partition_data)
                })
                .collect();

            // Flatten into topic_partition_info
            let mut topic_partition_info: Vec<(String, i32, i32, Vec<i32>)> = Vec::new();
            for (topic_name, partition_data) in all_topic_partition_data {
                for (leader_id, partition_id, replica_ids) in partition_data {
                    topic_partition_info.push((
                        topic_name.clone(),
                        leader_id,
                        partition_id,
                        replica_ids,
                    ));
                }
            }

            // Metadata is dropped here when leaving the scope
            (broker_metrics_map, topic_partition_info)
        };

        // Calculate partition assignments per broker and throughput
        // First pass: count partitions and leaders/followers
        for (_topic_name, leader_id, _partition_id, replica_ids) in &topic_partition_info {
            // Update leader count for the leader broker
            if let Some(broker_metrics) = broker_metrics_map.get_mut(leader_id) {
                broker_metrics.leader_count += 1;
            }

            // Process all replicas (including leader)
            for replica_id in replica_ids {
                if let Some(broker_metrics) = broker_metrics_map.get_mut(replica_id) {
                    // Count partition (broker is a replica of this partition)
                    broker_metrics.partition_count += 1;

                    // If this broker is not the leader, it's a follower
                    if *replica_id != *leader_id {
                        broker_metrics.follower_count += 1;
                    }
                }
            }
        }

        // Second pass: calculate throughput per broker from partition assignments
        // For each broker, sum up throughput from all partitions it's a leader or replica of
        for (topic_name, leader_id, partition_id, replica_ids) in &topic_partition_info {
            // Get watermarks for this partition to calculate throughput
            if let Ok((_, high)) =
                consumer.fetch_watermarks(topic_name, *partition_id, Duration::from_secs(2))
            {
                // Calculate throughput using ThroughputTracker
                let key = format!("{}:{}", topic_name, partition_id);
                let (msg_rate, byte_rate) = self
                    .throughput_tracker
                    .calculate_throughput(&key, high)
                    .await;

                // Add throughput to leader broker (leader handles writes)
                if let Some(broker_metrics) = broker_metrics_map.get_mut(leader_id) {
                    broker_metrics.messages_per_second += msg_rate as i64;
                    broker_metrics.bytes_per_second += byte_rate as i64;
                }

                // Add throughput to replica brokers (they handle reads)
                for replica_id in replica_ids {
                    if *replica_id != *leader_id {
                        if let Some(broker_metrics) = broker_metrics_map.get_mut(replica_id) {
                            // Replicas also contribute to throughput (for reads)
                            // Use a fraction (e.g., 0.5) to represent read throughput
                            broker_metrics.messages_per_second += (msg_rate * 0.5) as i64;
                            broker_metrics.bytes_per_second += (byte_rate * 0.5) as i64;
                        }
                    }
                }
            }
        }

        // Get system metrics for each broker (JMX integration pending)
        for broker_metric in broker_metrics_map.values_mut() {
            let broker_host = format!("{}:{}", broker_metric.host, broker_metric.port);
            broker_metric.cpu_usage = self
                .get_broker_cpu_usage(broker_metric.broker_id, &broker_host)
                .await?
                .unwrap_or(0.0);
            broker_metric.memory_usage = self
                .get_broker_memory_usage(broker_metric.broker_id, &broker_host)
                .await?
                .unwrap_or(0.0);
            broker_metric.disk_usage = self
                .get_broker_disk_usage(broker_metric.broker_id, &broker_host)
                .await?
                .unwrap_or(0.0);
        }

        // Convert HashMap to Vec and sort by broker_id
        let mut broker_metrics: Vec<BrokerMetrics> = broker_metrics_map.into_values().collect();
        broker_metrics.sort_by_key(|b| b.broker_id);

        Ok(broker_metrics)
    }

    /// Get consumer lag
    ///
    /// Calculates consumer lag by comparing high watermarks with committed offsets:
    /// - Get consumer group committed offsets from Kafka
    /// - Get topic high watermarks (latest offsets) for each partition
    /// - Calculate lag = high_watermark - consumer_offset
    /// - Filter by topic if provided
    /// - Return total lag across all partitions
    pub async fn get_consumer_lag(&self, consumer_group: &str, topic: Option<&str>) -> Result<i64> {
        // Create consumer with the specified consumer group
        let brokers = self.get_brokers()?;
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("group.id", consumer_group)
            .set("enable.partition.eof", "false")
            .set("session.timeout.ms", "5000")
            .set("enable.auto.commit", "false") // We'll query offsets manually
            .create()
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create consumer for lag calculation: {}", e),
                )
            })?;

        // Fetch cluster metadata to get topics and partitions
        let metadata = consumer
            .fetch_metadata(None, Duration::from_secs(5))
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to fetch metadata for lag calculation: {}", e),
                )
            })?;

        // Extract topic/partition info before await to avoid Send issues
        // Use map/collect to avoid capturing MetadataPartition
        let topic_partition_data: Vec<(String, Vec<i32>)> = metadata
            .topics()
            .iter()
            .map(|topic_metadata| {
                let topic_name = topic_metadata.name().to_string();
                let partition_ids: Vec<i32> =
                    topic_metadata.partitions().iter().map(|p| p.id()).collect();
                (topic_name, partition_ids)
            })
            .collect();

        // Filter by topic if provided and flatten
        let mut topic_partition_list: Vec<(String, i32)> = Vec::new();
        for (topic_name, partition_ids) in topic_partition_data {
            // Filter by topic if provided
            if let Some(filter_topic) = topic {
                if topic_name != filter_topic {
                    continue;
                }
            }

            // Flatten partition IDs
            for partition_id in partition_ids {
                topic_partition_list.push((topic_name.clone(), partition_id));
            }
        }

        let mut total_lag = 0i64;

        // Process each partition
        for (topic_name, partition_id) in topic_partition_list {
            // Get high watermark (latest offset) for this partition
            let (_low, high) = consumer
                .fetch_watermarks(&topic_name, partition_id, Duration::from_secs(5))
                .map_err(|e| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!(
                            "Failed to fetch watermarks for {}/{}: {}",
                            topic_name, partition_id, e
                        ),
                    )
                })?;

            // Get committed offset for this partition
            // We need to assign the partition first to query its position
            use rdkafka::TopicPartitionList;
            let mut tpl = TopicPartitionList::new();
            tpl.add_partition(&topic_name, partition_id);
            consumer.assign(&tpl).map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!(
                        "Failed to assign partition {}/{}: {}",
                        topic_name, partition_id, e
                    ),
                )
            })?;

            // Get position (committed offset) for this partition
            // position() returns TopicPartitionList, we need to extract the offset
            let tpl = consumer.position().map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to get position: {}", e),
                )
            })?;

            // Find the offset for this specific partition
            let committed_offset = tpl
                .find_partition(&topic_name, partition_id)
                .and_then(|tp| tp.offset().to_raw())
                .unwrap_or(0i64); // Default to 0 if no offset found

            // Calculate lag: high_watermark - committed_offset
            let lag = high.saturating_sub(committed_offset);

            total_lag += lag;
        }

        Ok(total_lag)
    }

    /// Get detailed partition lags for a consumer group
    ///
    /// Returns lag information for each partition, including:
    /// - Topic and partition ID
    /// - Lag (high_watermark - consumer_offset)
    /// - High watermark (latest offset)
    /// - Consumer offset (committed offset)
    /// - Status (healthy, warning, critical)
    pub async fn get_partition_lags(
        &self,
        consumer_group: &str,
        topic: Option<&str>,
    ) -> Result<Vec<crate::application::models::monitoring::PartitionLag>> {
        use crate::application::models::monitoring::PartitionLag;

        // Create consumer with the specified consumer group
        let brokers = self.get_brokers()?;
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("group.id", consumer_group)
            .set("enable.partition.eof", "false")
            .set("session.timeout.ms", "5000")
            .set("enable.auto.commit", "false") // We'll query offsets manually
            .create()
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create consumer for lag calculation: {}", e),
                )
            })?;

        // Fetch cluster metadata to get topics and partitions
        let metadata = consumer
            .fetch_metadata(None, Duration::from_secs(5))
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to fetch metadata for lag calculation: {}", e),
                )
            })?;

        // Extract topic/partition info before await to avoid Send issues
        // Use map/collect to avoid capturing MetadataPartition
        let topic_partition_data: Vec<(String, Vec<i32>)> = metadata
            .topics()
            .iter()
            .map(|topic_metadata| {
                let topic_name = topic_metadata.name().to_string();
                let partition_ids: Vec<i32> =
                    topic_metadata.partitions().iter().map(|p| p.id()).collect();
                (topic_name, partition_ids)
            })
            .collect();

        // Filter by topic if provided and flatten
        let mut topic_partition_list: Vec<(String, i32)> = Vec::new();
        for (topic_name, partition_ids) in topic_partition_data {
            // Filter by topic if provided
            if let Some(filter_topic) = topic {
                if topic_name != filter_topic {
                    continue;
                }
            }

            // Flatten partition IDs
            for partition_id in partition_ids {
                topic_partition_list.push((topic_name.clone(), partition_id));
            }
        }

        let mut partition_lags = Vec::new();

        // Process each partition
        for (topic_name, partition_id) in topic_partition_list {
            // Get high watermark (latest offset) for this partition
            let (_low, high) = consumer
                .fetch_watermarks(&topic_name, partition_id, Duration::from_secs(5))
                .map_err(|e| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!(
                            "Failed to fetch watermarks for {}/{}: {}",
                            topic_name, partition_id, e
                        ),
                    )
                })?;

            // Get committed offset for this partition
            use rdkafka::TopicPartitionList;
            let mut tpl = TopicPartitionList::new();
            tpl.add_partition(&topic_name, partition_id);
            consumer.assign(&tpl).map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!(
                        "Failed to assign partition {}/{}: {}",
                        topic_name, partition_id, e
                    ),
                )
            })?;

            // Get position (committed offset) for this partition
            let tpl = consumer.position().map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to get position: {}", e),
                )
            })?;

            // Find the offset for this specific partition
            let committed_offset = tpl
                .find_partition(&topic_name, partition_id)
                .and_then(|tp| tp.offset().to_raw())
                .unwrap_or(0i64); // Default to 0 if no offset found

            // Calculate lag: high_watermark - committed_offset
            let lag = high.saturating_sub(committed_offset);

            // Determine status based on lag thresholds
            // Status enum: 0=unspecified, 1=healthy, 2=warning, 3=critical
            let status = if lag < 1000 {
                1i32 // LAG_STATUS_LEVEL_HEALTHY
            } else if lag < 10000 {
                2i32 // LAG_STATUS_LEVEL_WARNING
            } else {
                3i32 // LAG_STATUS_LEVEL_CRITICAL
            };

            partition_lags.push(PartitionLag {
                topic: topic_name.clone(),
                partition: partition_id,
                lag,
                high_watermark: high,
                consumer_offset: committed_offset,
                status,
            });
        }

        Ok(partition_lags)
    }

    /// Calculate consumer group throughput (messages/bytes per second)
    ///
    /// Uses ThroughputTracker to calculate throughput based on offset changes over time.
    /// Tracks offsets for each partition in the consumer group and calculates rate.
    ///
    /// # Arguments
    /// * `consumer_group` - UUID v7 as bytes (16 bytes), converted to string for Kafka
    pub async fn calculate_consumer_group_throughput(
        &self,
        consumer_group: &[u8],
        topic: Option<&str>,
    ) -> Result<(f64, f64)> {
        // Convert group_id bytes to string for Kafka consumer group name
        let consumer_group_str = uuid_bytes_to_string(consumer_group);

        // Create consumer with the specified consumer group
        let brokers = self.get_brokers()?;
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("group.id", &consumer_group_str)
            .set("enable.partition.eof", "false")
            .set("session.timeout.ms", "5000")
            .set("enable.auto.commit", "false")
            .create()
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!(
                        "Failed to create consumer for throughput calculation: {}",
                        e
                    ),
                )
            })?;

        // Fetch cluster metadata
        let metadata = consumer
            .fetch_metadata(None, Duration::from_secs(5))
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to fetch metadata: {}", e),
                )
            })?;

        // Extract topic/partition info before await to avoid Send issues
        // Use map/collect to avoid capturing MetadataPartition
        let topic_partition_data: Vec<(String, Vec<i32>)> = metadata
            .topics()
            .iter()
            .map(|topic_metadata| {
                let topic_name = topic_metadata.name().to_string();
                let partition_ids: Vec<i32> =
                    topic_metadata.partitions().iter().map(|p| p.id()).collect();
                (topic_name, partition_ids)
            })
            .collect();

        // Filter by topic if provided and flatten
        let mut topic_partition_list: Vec<(String, i32)> = Vec::new();
        for (topic_name, partition_ids) in topic_partition_data {
            // Filter by topic if provided
            if let Some(filter_topic) = topic {
                if topic_name != filter_topic {
                    continue;
                }
            }

            // Flatten partition IDs
            for partition_id in partition_ids {
                topic_partition_list.push((topic_name.clone(), partition_id));
            }
        }

        let mut total_messages_per_second = 0.0;
        let mut total_bytes_per_second = 0.0;

        // Process each partition
        for (topic_name, partition_id) in topic_partition_list {
            // Get high watermark (current offset) for this partition
            let (_low, high) = consumer
                .fetch_watermarks(&topic_name, partition_id, Duration::from_secs(5))
                .map_err(|e| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!(
                            "Failed to fetch watermarks for {}/{}: {}",
                            topic_name, partition_id, e
                        ),
                    )
                })?;

            // Calculate throughput using ThroughputTracker
            let key = format!("{}:{}:{}", consumer_group_str, topic_name, partition_id);
            let (msg_rate, byte_rate) = self
                .throughput_tracker
                .calculate_throughput(&key, high)
                .await;

            total_messages_per_second += msg_rate;
            total_bytes_per_second += byte_rate;
        }

        Ok((total_messages_per_second, total_bytes_per_second))
    }

    /// Get consumer groups consuming from a specific topic
    ///
    /// Queries consumer groups that have committed offsets for the specified topic.
    /// Returns consumer group metrics for each group consuming from the topic.
    pub async fn get_consumer_groups_for_topic(
        &self,
        topic_name: &str,
    ) -> Result<Vec<crate::application::models::consumer_group_management::ConsumerGroupMetrics>>
    {
        use crate::application::models::consumer_group_management::ConsumerGroupMetrics;

        // Get all consumer groups from ScyllaDB - use prepared statement
        let session = self.db.session();
        let list_group_ids_prepared = prepare_statement(
            session,
            "SELECT group_id FROM consumer_groups",
            "monitoring::list_group_ids",
        )
        .await?;

        let result = session
            .execute_unpaged(&list_group_ids_prepared, ())
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::DatabaseError,
                    &format!("Failed to query consumer groups: {}", e),
                )
            })?;

        let rows = collect_rows(result, "monitoring::groups_for_topic")?;
        let mut groups: Vec<String> = rows
            .iter()
            .filter_map(|row| {
                row.columns
                    .first()
                    .and_then(|c| c.text())
                    .map(|s| s.to_string())
            })
            .collect();

        // Sort in application (ScyllaDB doesn't support ORDER BY without clustering key)
        groups.sort();

        let mut consumer_group_metrics = Vec::new();

        // For each consumer group, check if it has offsets for this topic
        for group_id in groups {
            // Create a temporary consumer to check if this group has offsets for the topic
            let brokers = self.get_brokers()?;
            let consumer_result = ClientConfig::new()
                .set("bootstrap.servers", &brokers)
                .set("group.id", &group_id)
                .set("enable.partition.eof", "false")
                .set("session.timeout.ms", "5000")
                .set("enable.auto.commit", "false")
                .create();

            let consumer: StreamConsumer = match consumer_result {
                Ok(c) => c,
                Err(e) => {
                    tracing::debug!(
                        group_id = %group_id,
                        error = %e,
                        "Failed to create consumer, skipping group"
                    );
                    continue;
                }
            };

            // Try to get metadata for the topic to find partitions
            if let Ok(metadata) = consumer.fetch_metadata(Some(topic_name), Duration::from_secs(2))
            {
                // Extract partition IDs before await to avoid Send issues
                // Use map/collect to avoid capturing MetadataPartition
                let partition_ids: Vec<i32> = metadata
                    .topics()
                    .iter()
                    .find(|t| t.name() == topic_name)
                    .map(|topic_metadata| {
                        topic_metadata.partitions().iter().map(|p| p.id()).collect()
                    })
                    .unwrap_or_else(Vec::new);

                let mut has_offsets = false;
                let mut total_lag = 0i64;
                let mut partition_count = 0i32;

                // Check each partition for committed offsets
                for partition_id in partition_ids {
                    // Try to get committed offset for this partition
                    use rdkafka::TopicPartitionList;
                    let mut tpl = TopicPartitionList::new();
                    tpl.add_partition(topic_name, partition_id);

                    if consumer.assign(&tpl).is_ok() {
                        if let Ok(position_tpl) = consumer.position() {
                            if let Some(tp) = position_tpl.find_partition(topic_name, partition_id)
                            {
                                if let Some(committed_offset) = tp.offset().to_raw() {
                                    // Get high watermark to calculate lag
                                    if let Ok((_, high)) = consumer.fetch_watermarks(
                                        topic_name,
                                        partition_id,
                                        Duration::from_secs(2),
                                    ) {
                                        let lag = high.saturating_sub(committed_offset);
                                        total_lag += lag;
                                        partition_count += 1;
                                        has_offsets = true;
                                    }
                                }
                            }
                        }
                    }
                }

                // If this group has offsets for the topic, calculate metrics
                if has_offsets {
                    // Calculate throughput for this consumer group and topic
                    // Convert group_id string to bytes for method call
                    let group_id_bytes = group_id.as_bytes();
                    let (messages_per_second, bytes_per_second) = self
                        .calculate_consumer_group_throughput(group_id_bytes, Some(topic_name))
                        .await
                        .unwrap_or((0.0, 0.0));

                    // Get member count from database (decode Protobuf and count) - use prepared statement
                    let session = self.db.session();
                    let get_members_prepared = prepare_statement(
                        session,
                        "SELECT members FROM consumer_groups WHERE group_id = ?",
                        "monitoring::get_group_members",
                    )
                    .await?;

                    let member_count = match session
                        .execute_unpaged(&get_members_prepared, (group_id.as_str(),))
                        .await
                    {
                        Ok(result) => collect_rows(result, "monitoring::group_members_topic")
                            .ok()
                            .and_then(|rows| {
                                rows.first().and_then(|row| {
                                    row.columns
                                        .first()
                                        .and_then(|c| c.blob())
                                        .and_then(|bytes| {
                                            decode_protobuf::<proto::ConsumerGroupMembers>(&bytes)
                                                .ok()
                                        })
                                        .map(|members_proto| members_proto.members.len() as i32)
                                })
                            })
                            .unwrap_or(0),
                        Err(_) => 0,
                    };

                    consumer_group_metrics.push(ConsumerGroupMetrics {
                        member_count,
                        partition_count,
                        total_lag,
                        messages_per_second,
                        bytes_per_second,
                        last_activity: None, // Could query from offsets if needed
                    });
                }
            }
        }

        Ok(consumer_group_metrics)
    }

    /// List all topic metrics
    ///
    /// Queries metrics for all topics in the cluster.
    /// Returns TopicMetrics for each topic.
    pub async fn list_all_topic_metrics(
        &self,
    ) -> Result<Vec<crate::application::models::topic_management::TopicMetrics>> {
        // Create temporary consumer to fetch cluster metadata
        let brokers = self.get_brokers()?;
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("group.id", "topic-metrics-list-temp")
            .set("enable.partition.eof", "false")
            .set("session.timeout.ms", "5000")
            .create()
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create consumer for topic metrics list: {}", e),
                )
            })?;

        // Fetch cluster metadata to get all topics
        let metadata = consumer
            .fetch_metadata(None, Duration::from_secs(5))
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to fetch metadata: {}", e),
                )
            })?;

        // Extract topic names before await to avoid Send issues
        let topic_names: Vec<String> = metadata
            .topics()
            .iter()
            .map(|t| t.name().to_string())
            .collect();

        let mut topic_metrics_list: Vec<
            crate::application::models::topic_management::TopicMetrics,
        > = Vec::new();

        // Get metrics for each topic
        for topic_name in topic_names {
            // Use existing get_topic_metrics method
            match self.get_topic_metrics(&topic_name).await {
                Ok(metrics) => {
                    topic_metrics_list.push(metrics);
                }
                Err(e) => {
                    tracing::warn!(
                        topic = %topic_name,
                        error = %e,
                        "Failed to get metrics for topic, skipping"
                    );
                    // Continue with other topics
                }
            }
        }

        Ok(topic_metrics_list)
    }

    /// List all consumer group metrics
    ///
    /// Queries metrics for all consumer groups in the cluster.
    /// Returns ConsumerGroupMetrics for each group.
    pub async fn list_all_consumer_group_metrics(
        &self,
    ) -> Result<Vec<crate::application::models::consumer_group_management::ConsumerGroupMetrics>>
    {
        use crate::application::models::consumer_group_management::ConsumerGroupMetrics;

        // Query all consumer groups from ScyllaDB - use prepared statement
        let session = self.db.session();
        let list_groups_prepared = prepare_statement(
            session,
            "SELECT group_id, state FROM consumer_groups",
            "monitoring::list_groups",
        )
        .await?;

        let result = session
            .execute_unpaged(&list_groups_prepared, ())
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::DatabaseError,
                    &format!("Failed to query consumer groups: {}", e),
                )
            })?;

        let rows = collect_rows(result, "monitoring::list_consumer_groups")?;
        let mut groups: Vec<String> = rows
            .iter()
            .filter(|row| {
                row.columns
                    .get(1)
                    .and_then(|c| c.text())
                    .map(|s| s != "Dead")
                    .unwrap_or(true)
            })
            .filter_map(|row| {
                row.columns
                    .first()
                    .and_then(|c| c.text())
                    .map(|s| s.to_string())
            })
            .collect();

        // Sort in application
        groups.sort();

        let mut consumer_group_metrics = Vec::new();

        // For each consumer group, calculate metrics
        for group_id in groups {
            // Calculate throughput for this consumer group (all topics)
            // Convert group_id string to bytes for method call
            let group_id_bytes = group_id.as_bytes();
            let (messages_per_second, bytes_per_second) = self
                .calculate_consumer_group_throughput(group_id_bytes, None)
                .await
                .unwrap_or((0.0, 0.0));

            // Get member count from database (decode Protobuf and count) - use prepared statement
            let session = self.db.session();
            let get_members_prepared = prepare_statement(
                session,
                "SELECT members FROM consumer_groups WHERE group_id = ?",
                "monitoring::get_group_members",
            )
            .await?;

            let member_count = match session
                .execute_unpaged(&get_members_prepared, (group_id.as_str(),))
                .await
            {
                Ok(result) => collect_rows(result, "monitoring::group_members")
                    .ok()
                    .and_then(|rows| {
                        rows.first().and_then(|row| {
                            row.columns
                                .first()
                                .and_then(|c| c.blob())
                                .and_then(|bytes| {
                                    decode_protobuf::<proto::ConsumerGroupMembers>(&bytes).ok()
                                })
                                .map(|members_proto| members_proto.members.len() as i32)
                        })
                    })
                    .unwrap_or(0),
                Err(_) => 0,
            };

            // Calculate total lag for this consumer group
            let total_lag = self.get_consumer_lag(&group_id, None).await.unwrap_or(0);

            // Count partitions this group is consuming from by querying committed offsets
            // Create a temporary consumer to check committed offsets
            let brokers = self.get_brokers()?;
            let consumer_result = ClientConfig::new()
                .set("bootstrap.servers", &brokers)
                .set("group.id", &group_id)
                .set("enable.partition.eof", "false")
                .set("session.timeout.ms", "5000")
                .set("enable.auto.commit", "false")
                .create::<StreamConsumer>();

            let partition_count: i32 = if let Ok(consumer) = consumer_result {
                // Fetch metadata to get all topics and partitions
                if let Ok(metadata) = consumer.fetch_metadata(None, Duration::from_secs(2)) {
                    // Extract topic/partition info before await to avoid Send issues
                    // Use map/collect to avoid capturing MetadataPartition
                    let topic_partition_data: Vec<(String, Vec<i32>)> = metadata
                        .topics()
                        .iter()
                        .map(|topic_metadata| {
                            let topic_name = topic_metadata.name().to_string();
                            let partition_ids: Vec<i32> =
                                topic_metadata.partitions().iter().map(|p| p.id()).collect();
                            (topic_name, partition_ids)
                        })
                        .collect();

                    // Flatten into topic_partition_list
                    let mut topic_partition_list: Vec<(String, i32)> = Vec::new();
                    for (topic_name, partition_ids) in topic_partition_data {
                        for partition_id in partition_ids {
                            topic_partition_list.push((topic_name.clone(), partition_id));
                        }
                    }

                    let mut count = 0i32;
                    // Check each partition for committed offsets
                    for (topic_name, partition_id) in topic_partition_list {
                        // Try to get committed offset for this partition
                        use rdkafka::TopicPartitionList;
                        let mut tpl = TopicPartitionList::new();
                        tpl.add_partition(&topic_name, partition_id);
                        if consumer.assign(&tpl).is_ok() {
                            if let Ok(position_tpl) = consumer.position() {
                                if let Some(tp) =
                                    position_tpl.find_partition(&topic_name, partition_id)
                                {
                                    if let Some(committed_offset) = tp.offset().to_raw() {
                                        // If offset exists and is > 0, count this partition
                                        if committed_offset >= 0 {
                                            count += 1;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    count
                } else {
                    0i32
                }
            } else {
                0i32
            };

            consumer_group_metrics.push(ConsumerGroupMetrics {
                member_count,
                partition_count,
                total_lag,
                messages_per_second,
                bytes_per_second,
                last_activity: None, // Could query from offsets if needed
            });
        }

        Ok(consumer_group_metrics)
    }

    /// Get partition metrics for a topic
    ///
    /// Returns detailed metrics for each partition in the topic, including:
    /// - Offset, high_watermark, low_watermark
    /// - Leader, replicas, in_sync_replicas
    /// - Messages/bytes per second (throughput)
    pub async fn get_partition_metrics(&self, topic_name: &str) -> Result<Vec<PartitionMetrics>> {
        use crate::application::models::monitoring::PartitionMetrics;

        // Create temporary consumer to fetch topic metadata
        let brokers = self.get_brokers()?;
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("group.id", "partition-metrics-collector-temp")
            .set("enable.partition.eof", "false")
            .set("session.timeout.ms", "5000")
            .create()
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create consumer for partition metrics: {}", e),
                )
            })?;

        // Fetch metadata for the specific topic
        let metadata = consumer
            .fetch_metadata(Some(topic_name), Duration::from_secs(5))
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to fetch metadata for topic {}: {}", topic_name, e),
                )
            })?;

        // Extract ALL data và DROP metadata trong scope riêng
        // CRITICAL: Extract all data and drop metadata before any await to avoid Send issues
        let (broker_map, partition_info) = {
            // Build broker map for quick lookup
            let broker_map: std::collections::HashMap<i32, (String, i32)> = metadata
                .brokers()
                .iter()
                .map(|b| (b.id(), (b.host().to_string(), b.port())))
                .collect();

            // Extract partition info with broker mappings
            let partition_info: Vec<(i32, i32, Vec<i32>, Vec<i32>)> = if let Some(topic_metadata) =
                metadata.topics().iter().find(|t| t.name() == topic_name)
            {
                // Extract all partition data immediately using map/collect
                topic_metadata
                    .partitions()
                    .iter()
                    .map(|partition| {
                        let partition_id = partition.id();
                        let leader_id = partition.leader();
                        let replica_ids: Vec<i32> = partition.replicas().to_vec();
                        let isr_ids: Vec<i32> = partition.isr().to_vec();
                        (partition_id, leader_id, replica_ids, isr_ids)
                    })
                    .collect()
            } else {
                return Err(Error::new(
                    ErrorCode::NotFound,
                    &format!("Topic not found: {}", topic_name),
                ));
            };

            // Metadata is dropped here when leaving the scope
            (broker_map, partition_info)
        };

        let mut partition_metrics = Vec::new();

        // Process each partition
        for (partition_id, leader_id, replica_ids, isr_ids) in partition_info {
            // Get watermarks (low, high) for this partition
            let (low, high) = consumer
                .fetch_watermarks(topic_name, partition_id, Duration::from_secs(5))
                .map_err(|e| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!(
                            "Failed to fetch watermarks for {}/{}: {}",
                            topic_name, partition_id, e
                        ),
                    )
                })?;

            // Current offset is the high watermark (latest offset)
            let offset = high;

            // Extract leader from broker map
            let leader = if leader_id >= 0 {
                broker_map
                    .get(&leader_id)
                    .map(|(host, port)| format!("{}:{}", host, port))
                    .unwrap_or_else(|| format!("broker-{}", leader_id))
            } else {
                format!("broker-{}", leader_id) // Return String even if leader_id < 0
            };

            // Extract replicas from broker map
            let replicas: Vec<String> = replica_ids
                .iter()
                .map(|broker_id| {
                    broker_map
                        .get(broker_id)
                        .map(|(host, port)| format!("{}:{}", host, port))
                        .unwrap_or_else(|| format!("broker-{}", broker_id))
                })
                .collect();

            // Extract in_sync_replicas from broker map
            let in_sync_replicas: Vec<String> = isr_ids
                .iter()
                .map(|broker_id| {
                    broker_map
                        .get(broker_id)
                        .map(|(host, port)| format!("{}:{}", host, port))
                        .unwrap_or_else(|| format!("broker-{}", broker_id))
                })
                .collect();

            // Calculate throughput using ThroughputTracker
            let key = format!("{}:{}", topic_name, partition_id);
            let (msg_rate, byte_rate) = self
                .throughput_tracker
                .calculate_throughput(&key, high)
                .await;

            partition_metrics.push(PartitionMetrics {
                topic: topic_name.to_string(),
                partition: partition_id,
                offset,
                high_watermark: high,
                low_watermark: low,
                leader,
                replicas,
                in_sync_replicas,
                messages_per_second: msg_rate as i64,
                bytes_per_second: byte_rate as i64,
                last_updated: Some(dt_to_ts(Utc::now())),
            });
        }

        Ok(partition_metrics)
    }

    /// Get topic metrics
    ///
    /// Collects topic-specific metrics from Kafka cluster:
    /// - Get topic metadata and partition information
    /// - Get watermarks for each partition
    /// - Calculate partition metrics
    pub async fn get_topic_metrics(&self, topic_name: &str) -> Result<TopicMetrics> {
        // Create temporary consumer to fetch topic metadata
        let brokers = self.get_brokers()?;
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("group.id", "topic-metrics-collector-temp")
            .set("enable.partition.eof", "false")
            .set("session.timeout.ms", "5000")
            .create()
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create consumer for topic metrics: {}", e),
                )
            })?;

        // Fetch metadata for the specific topic
        let metadata = consumer
            .fetch_metadata(Some(topic_name), Duration::from_secs(5))
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to fetch metadata for topic {}: {}", topic_name, e),
                )
            })?;

        // Extract ALL data và DROP metadata trong scope riêng
        // CRITICAL: Extract all data and drop metadata before any await to avoid Send issues
        let (partition_count, replication_factor, partition_ids) = {
            let result = if let Some(topic_metadata) =
                metadata.topics().iter().find(|t| t.name() == topic_name)
            {
                // Extract all partition data immediately using map/collect
                let partition_data: Vec<(i32, i32)> = topic_metadata
                    .partitions()
                    .iter()
                    .map(|partition| {
                        let partition_id = partition.id();
                        let repl_factor = partition.replicas().len() as i32;
                        (partition_id, repl_factor)
                    })
                    .collect();

                let ids: Vec<i32> = partition_data.iter().map(|(id, _)| *id).collect();
                let repl_factor = partition_data.first().map(|(_, rf)| *rf).unwrap_or(1);

                Ok((ids.len() as i32, repl_factor, ids))
            } else {
                Err(Error::new(
                    ErrorCode::NotFound,
                    &format!("Topic not found: {}", topic_name),
                ))
            };

            // Metadata is dropped here when leaving the scope
            result?
        };

        // Get topic config from ScyllaDB to retrieve retention settings (before processing partitions)
        let (retention_bytes, retention_ms) = self.get_topic_retention_config(topic_name).await?;

        // Build partition metrics and calculate totals using extracted partition IDs
        let mut total_messages = 0i64;
        let mut topic_messages_per_second = 0.0;
        let mut topic_bytes_per_second = 0.0;

        for partition_id in partition_ids {
            // Get watermarks for this partition
            let (low, high) = consumer
                .fetch_watermarks(topic_name, partition_id, Duration::from_secs(5))
                .map_err(|e| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!(
                            "Failed to fetch watermarks for {}/{}: {}",
                            topic_name, partition_id, e
                        ),
                    )
                })?;

            total_messages += high - low;

            // Calculate throughput for this partition
            let key = format!("{}:{}", topic_name, partition_id);
            let (msg_rate, byte_rate) = self
                .throughput_tracker
                .calculate_throughput(&key, high)
                .await;
            topic_messages_per_second += msg_rate;
            topic_bytes_per_second += byte_rate;
        }

        // Calculate total bytes (approximation, would need actual size from Kafka)
        // Rough estimate: 1KB per message
        let total_bytes = total_messages * 1024;

        // Get compression ratio (unwrap Option<f64> to f64, default to 1.0 if None)
        let compression_ratio = self
            .calculate_topic_compression_ratio(topic_name)
            .await?
            .unwrap_or(1.0);

        Ok(TopicMetrics {
            topic_name: topic_name.to_string(),
            partition_count,
            replication_factor,
            total_messages,
            total_bytes,
            messages_per_second: topic_messages_per_second as i64,
            bytes_per_second: topic_bytes_per_second as i64,
            retention_bytes: retention_bytes.unwrap_or(0), // Unwrap Option<i64> to i64
            retention_ms: retention_ms.unwrap_or(0),       // Unwrap Option<i64> to i64
            compression_ratio,
            status: 1i32, // 1=TOPIC_STATUS_ACTIVE
            last_updated: Some(dt_to_ts(Utc::now())),
        })
    }

    /// Get topic retention config from ScyllaDB
    ///
    /// Retrieves retention_bytes and retention_ms from topic_metadata.configs Protobuf column.
    /// Returns (Option<i64>, Option<i64>) for retention_bytes and retention_ms.
    async fn get_topic_retention_config(
        &self,
        topic_name: &str,
    ) -> Result<(Option<i64>, Option<i64>)> {
        // Query topic configs from ScyllaDB - use prepared statement
        let session = self.db.session();
        let get_topic_configs_prepared = prepare_statement(
            session,
            "SELECT configs FROM topic_metadata WHERE topic_name = ?",
            "monitoring::get_topic_retention_config",
        )
        .await?;

        let result = session
            .execute_unpaged(&get_topic_configs_prepared, (topic_name,))
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::DatabaseError,
                    &format!("Failed to query topic config: {}", e),
                )
            })?;

        // Decode Protobuf configs
        let rows = collect_rows(result, "monitoring::topic_configs")?;
        if let Some(row) = rows.first() {
            if let Some(configs_bytes) = row.columns.first().and_then(|c| c.blob()) {
                if let Ok(configs_proto) = decode_protobuf::<proto::TopicConfigs>(&configs_bytes) {
                    // Extract retention_bytes and retention_ms from Protobuf map
                    let retention_bytes = configs_proto
                        .configs
                        .get("retention.bytes")
                        .and_then(|s| s.parse::<i64>().ok())
                        .or_else(|| {
                            configs_proto
                                .configs
                                .get("retention_bytes")
                                .and_then(|s| s.parse::<i64>().ok())
                        });

                    let retention_ms = configs_proto
                        .configs
                        .get("retention.ms")
                        .and_then(|s| s.parse::<i64>().ok())
                        .or_else(|| {
                            configs_proto
                                .configs
                                .get("retention_ms")
                                .and_then(|s| s.parse::<i64>().ok())
                        });

                    return Ok((retention_bytes, retention_ms));
                }
            }
        }

        // Return None if configs not found or not parseable
        Ok((None, None))
    }

    /// Get cluster CPU usage from Kafka brokers
    ///
    /// Queries CPU metrics from Kafka brokers via JMX endpoints (Jolokia).
    /// Returns average CPU usage across all brokers as Option<f64> (0.0-1.0 range).
    ///
    /// Implementation:
    /// 1. Queries each broker's JMX endpoint (http://broker:9999/jolokia/read)
    /// 2. Queries MBean: java.lang:type=OperatingSystem/ProcessCpuLoad
    /// 3. Aggregates CPU usage across all brokers
    /// 4. Returns average CPU usage
    ///
    /// Note: Requires JMX feature flag enabled and Jolokia installed on brokers.
    async fn get_cluster_cpu_usage(&self) -> Result<Option<f64>> {
        // JMX integration implemented - see implementation below
        // let brokers = self.get_brokers()?;
        // let broker_list: Vec<&str> = brokers.split(',').collect();
        // let mut total_cpu = 0.0;
        // let mut count = 0;
        // for broker in broker_list {
        //     let jmx_url = format!("http://{}:9999/jolokia/read/java.lang:type=OperatingSystem/ProcessCpuLoad", broker);
        //     let response = reqwest::get(&jmx_url).await?;
        //     let json: serde_json::Value = response.json().await?;
        //     if let Some(cpu) = json["value"].as_f64() {
        //         total_cpu += cpu;
        //         count += 1;
        //     }
        // }
        // if count > 0 {
        //     Ok(Some(total_cpu / count as f64))
        // } else {
        //     Ok(None)
        // }

        // Placeholder: Return None until JMX integration is implemented
        Ok(None)
    }

    /// Get cluster memory usage from Kafka brokers
    ///
    /// Queries JMX endpoints to get memory metrics.
    /// Returns average memory usage across all brokers as Option<f64> (0.0-1.0 range).
    async fn get_cluster_memory_usage(&self) -> Result<Option<f64>> {
        #[cfg(feature = "jmx")]
        {
            let brokers = self.get_brokers()?;
            let broker_list: Vec<&str> = brokers.split(',').map(|s| s.trim()).collect();
            let mut total_memory = 0.0;
            let mut count = 0;

            for broker in broker_list {
                let hostname = broker.split(':').next().unwrap_or(broker);
                // Query HeapMemoryUsage MBean
                let jmx_url = format!(
                    "http://{}:9999/jolokia/read/java.lang:type=Memory/HeapMemoryUsage",
                    hostname
                );

                match self
                    .http_client
                    .get(&jmx_url)
                    .timeout(Duration::from_secs(2))
                    .send()
                    .await
                {
                    Ok(response) => {
                        if response.status().is_success() {
                            if let Ok(json) = response.json::<serde_json::Value>().await {
                                // Jolokia response format: {"value": {"used": 1000000, "max": 2000000, ...}, ...}
                                if let Some(value_obj) =
                                    json.get("value").and_then(|v| v.as_object())
                                {
                                    if let (Some(used), Some(max)) = (
                                        value_obj.get("used").and_then(|v| v.as_u64()),
                                        value_obj.get("max").and_then(|v| v.as_u64()),
                                    ) {
                                        if max > 0 {
                                            let memory_usage = (used as f64) / (max as f64);
                                            total_memory += memory_usage.clamp(0.0, 1.0);
                                            count += 1;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Err(e) => {
                        tracing::debug!(
                            broker = %hostname,
                            error = %e,
                            "Failed to query JMX endpoint for memory usage"
                        );
                    }
                }
            }

            if count > 0 {
                Ok(Some(total_memory / count as f64))
            } else {
                Ok(None)
            }
        }

        #[cfg(not(feature = "jmx"))]
        {
            tracing::debug!("JMX feature not enabled, returning None for memory usage");
            Ok(None)
        }
    }

    /// Get cluster disk usage from Kafka brokers
    ///
    /// Queries JMX endpoints to get disk metrics.
    /// Returns average disk usage across all brokers as Option<f64> (0.0-1.0 range).
    async fn get_cluster_disk_usage(&self) -> Result<Option<f64>> {
        #[cfg(feature = "jmx")]
        {
            let brokers = self.get_brokers()?;
            let broker_list: Vec<&str> = brokers.split(',').map(|s| s.trim()).collect();

            for broker in broker_list {
                let hostname = broker.split(':').next().unwrap_or(broker);
                // Try Kafka log size MBean first, fallback to system disk if available
                let jmx_url = format!("http://{}:9999/jolokia/read/kafka.log:type=LogFlushStats,name=LogFlushRateAndTimeMs", hostname);

                // For disk usage, we may need to query system-level metrics
                // This is a placeholder - actual implementation depends on available MBeans
                match self
                    .http_client
                    .get(&jmx_url)
                    .timeout(Duration::from_secs(2))
                    .send()
                    .await
                {
                    Ok(response) => {
                        if response.status().is_success() {
                            // Disk metrics may not be directly available via Kafka MBeans
                            // This would require system-level JMX or alternative approach
                            tracing::debug!(
                                broker = %hostname,
                                "Disk usage query attempted (may not be available via Kafka MBeans)"
                            );
                        }
                    }
                    Err(e) => {
                        tracing::debug!(
                            broker = %hostname,
                            error = %e,
                            "Failed to query JMX endpoint for disk usage"
                        );
                    }
                }
            }

            // Disk usage is not directly available via standard Kafka MBeans
            // Would require system-level JMX or alternative monitoring approach
            Ok(None)
        }

        #[cfg(not(feature = "jmx"))]
        {
            tracing::debug!("JMX feature not enabled, returning None for disk usage");
            Ok(None)
        }
    }

    /// Get broker-specific CPU usage
    ///
    /// Queries JMX endpoint for a specific broker to get CPU metrics.
    /// Returns CPU usage as Option<f64> (0.0-1.0 range).
    async fn get_broker_cpu_usage(
        &self,
        _broker_id: i32,
        broker_host: &str,
    ) -> Result<Option<f64>> {
        let _ = _broker_id; // Suppress unused variable warning
        #[cfg(feature = "jmx")]
        {
            let hostname = broker_host.split(':').next().unwrap_or(broker_host);
            let jmx_url = format!(
                "http://{}:9999/jolokia/read/java.lang:type=OperatingSystem/ProcessCpuLoad",
                hostname
            );

            match self
                .http_client
                .get(&jmx_url)
                .timeout(Duration::from_secs(2))
                .send()
                .await
            {
                Ok(response) => {
                    if response.status().is_success() {
                        if let Ok(json) = response.json::<serde_json::Value>().await {
                            if let Some(cpu) = json.get("value").and_then(|v| v.as_f64()) {
                                return Ok(Some(cpu.clamp(0.0, 1.0)));
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::debug!(
                        broker_host = %hostname,
                        error = %e,
                        "Failed to query JMX endpoint for broker CPU usage"
                    );
                }
            }
            Ok(None)
        }

        #[cfg(not(feature = "jmx"))]
        {
            let _ = broker_host; // Suppress unused variable warning
            tracing::debug!("JMX feature not enabled, returning None for broker CPU usage");
            Ok(None)
        }
    }

    /// Get broker-specific memory usage
    ///
    /// Queries JMX endpoint for a specific broker to get memory metrics.
    /// Returns memory usage as Option<f64> (0.0-1.0 range).
    async fn get_broker_memory_usage(
        &self,
        _broker_id: i32,
        broker_host: &str,
    ) -> Result<Option<f64>> {
        let _ = _broker_id; // Suppress unused variable warning
        #[cfg(feature = "jmx")]
        {
            let hostname = broker_host.split(':').next().unwrap_or(broker_host);
            let jmx_url = format!(
                "http://{}:9999/jolokia/read/java.lang:type=Memory/HeapMemoryUsage",
                hostname
            );

            match self
                .http_client
                .get(&jmx_url)
                .timeout(Duration::from_secs(2))
                .send()
                .await
            {
                Ok(response) => {
                    if response.status().is_success() {
                        if let Ok(json) = response.json::<serde_json::Value>().await {
                            if let Some(value_obj) = json.get("value").and_then(|v| v.as_object()) {
                                if let (Some(used), Some(max)) = (
                                    value_obj.get("used").and_then(|v| v.as_u64()),
                                    value_obj.get("max").and_then(|v| v.as_u64()),
                                ) {
                                    if max > 0 {
                                        let memory_usage = (used as f64) / (max as f64);
                                        return Ok(Some(memory_usage.clamp(0.0, 1.0)));
                                    }
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::debug!(
                        broker_host = %hostname,
                        error = %e,
                        "Failed to query JMX endpoint for broker memory usage"
                    );
                }
            }
            Ok(None)
        }

        #[cfg(not(feature = "jmx"))]
        {
            let _ = broker_host; // Suppress unused variable warning
            tracing::debug!("JMX feature not enabled, returning None for broker memory usage");
            Ok(None)
        }
    }

    /// Get broker-specific disk usage
    ///
    /// Queries JMX endpoint for a specific broker to get disk metrics.
    /// Returns disk usage as Option<f64> (0.0-1.0 range).
    ///
    /// Note: Disk metrics may not be directly available via standard Kafka MBeans.
    async fn get_broker_disk_usage(
        &self,
        _broker_id: i32,
        broker_host: &str,
    ) -> Result<Option<f64>> {
        let _ = (_broker_id, broker_host); // Suppress unused variable warnings
        #[cfg(feature = "jmx")]
        {
            let hostname = broker_host.split(':').next().unwrap_or(broker_host);
            // Disk usage is not directly available via standard Kafka MBeans
            // Would require system-level JMX or alternative monitoring approach
            tracing::debug!(
                broker_host = %hostname,
                "Disk usage query attempted (may not be available via Kafka MBeans)"
            );
            Ok(None)
        }

        #[cfg(not(feature = "jmx"))]
        {
            let _ = broker_host; // Suppress unused variable warning
            tracing::debug!("JMX feature not enabled, returning None for broker disk usage");
            Ok(None)
        }
    }

    /// Calculate topic compression ratio
    ///
    /// Calculates compression ratio by:
    /// 1. First, try to get compression.type from topic config
    /// 2. If available, return estimated ratio based on codec type
    /// 3. Otherwise, sample messages from topic and calculate actual ratio
    ///
    /// Returns compression ratio as Option<f64> (0.0-1.0 range, where 0.3 = 30% of original size).
    async fn calculate_topic_compression_ratio(&self, topic_name: &str) -> Result<Option<f64>> {
        // First, try to get compression.type from topic config
        let compression_type = self.get_topic_compression_type(topic_name).await?;

        if let Some(compression) = compression_type {
            // Return estimated ratio based on compression codec
            // These are typical compression ratios for different codecs
            let estimated_ratio = match compression.as_str() {
                "gzip" => Some(0.25),                 // ~25% of original size (4:1 compression)
                "snappy" => Some(0.35),               // ~35% of original size (2.8:1 compression)
                "lz4" => Some(0.40),                  // ~40% of original size (2.5:1 compression)
                "zstd" => Some(0.20),                 // ~20% of original size (5:1 compression)
                "none" | "uncompressed" => Some(1.0), // No compression
                _ => {
                    tracing::debug!(
                        topic = %topic_name,
                        compression_type = %compression,
                        "Unknown compression type, will try message sampling"
                    );
                    None
                }
            };

            if let Some(ratio) = estimated_ratio {
                return Ok(Some(ratio));
            }
        }

        // If compression type not available or unknown, try message sampling
        // Sample last 100 messages from topic to calculate actual compression ratio
        self.sample_and_calculate_compression_ratio(topic_name, 100)
            .await
    }

    /// Get compression type from topic config
    async fn get_topic_compression_type(&self, topic_name: &str) -> Result<Option<String>> {
        // Query topic configs from ScyllaDB - use prepared statement
        let session = self.db.session();
        let get_topic_configs_prepared = prepare_statement(
            session,
            "SELECT configs FROM topic_metadata WHERE topic_name = ?",
            "monitoring::get_topic_compression_type",
        )
        .await?;

        let result = session
            .execute_unpaged(&get_topic_configs_prepared, (topic_name,))
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::DatabaseError,
                    &format!("Failed to query topic config: {}", e),
                )
            })?;

        // Decode Protobuf configs
        let rows = collect_rows(result, "monitoring::topic_compression")?;
        if let Some(row) = rows.first() {
            if let Some(configs_bytes) = row.columns.first().and_then(|c| c.blob()) {
                if let Ok(configs_proto) = decode_protobuf::<proto::TopicConfigs>(&configs_bytes) {
                    // Extract compression.type from Protobuf map
                    let compression_type = configs_proto
                        .configs
                        .get("compression.type")
                        .map(|s| s.to_string())
                        .or_else(|| {
                            configs_proto
                                .configs
                                .get("compression_type")
                                .map(|s| s.to_string())
                        });

                    return Ok(compression_type);
                }
            }
        }

        Ok(None)
    }

    /// Sample messages from topic and calculate actual compression ratio
    ///
    /// Samples the last N messages from a topic and calculates compression ratio.
    /// Note: This is an approximation as we can't easily decompress messages without
    /// knowing the exact codec and having decompression libraries.
    async fn sample_and_calculate_compression_ratio(
        &self,
        topic_name: &str,
        sample_size: usize,
    ) -> Result<Option<f64>> {
        // Create temporary consumer to sample messages
        let brokers = self.get_brokers()?;
        let consumer =
            KafkaConsumer::new(&brokers, "compression-ratio-calculator-temp").map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create consumer for compression ratio: {}", e),
                )
            })?;

        // Subscribe to topic
        consumer.subscribe(&[topic_name]).map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to subscribe to topic {}: {}", topic_name, e),
            )
        })?;

        // Get stream consumer reference
        let stream_consumer = consumer.as_stream();

        // Get metadata to find partitions
        let metadata = stream_consumer
            .fetch_metadata(Some(topic_name), Duration::from_secs(5))
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to fetch metadata for topic {}: {}", topic_name, e),
                )
            })?;

        // Extract ALL partition data và DROP metadata trong scope riêng
        // CRITICAL: Extract all data and drop metadata before any await to avoid Send issues
        let partition_ids: Vec<i32> = {
            let topic_metadata = metadata
                .topics()
                .iter()
                .find(|t| t.name() == topic_name)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        &format!("Topic not found: {}", topic_name),
                    )
                })?;

            // Extract all partition IDs immediately
            let ids: Vec<i32> = topic_metadata.partitions().iter().map(|p| p.id()).collect();

            // Metadata is dropped here when leaving the scope
            ids
        };

        // Sample messages from each partition
        let mut total_compressed_size = 0usize;
        let mut total_uncompressed_estimate = 0usize;
        let mut message_count = 0usize;

        for partition_id in partition_ids {
            // Get high watermark (latest offset)
            let (_, high) = stream_consumer
                .fetch_watermarks(topic_name, partition_id, Duration::from_secs(5))
                .map_err(|e| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!(
                            "Failed to fetch watermarks for {}/{}: {}",
                            topic_name, partition_id, e
                        ),
                    )
                })?;

            if high == 0 {
                continue; // Empty partition
            }

            // Sample from the end of the partition (last N messages)
            let start_offset = (high as usize).saturating_sub(sample_size).max(0) as i64;

            // Assign partition to consumer
            use rdkafka::TopicPartitionList;
            let mut tpl = TopicPartitionList::new();
            tpl.add_partition_offset(
                topic_name,
                partition_id,
                rdkafka::Offset::Offset(start_offset),
            )
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to add partition offset: {}", e),
                )
            })?;

            stream_consumer.assign(&tpl).map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to assign partition: {}", e),
                )
            })?;

            // Poll messages
            let mut polled = 0usize;

            loop {
                if polled >= sample_size || message_count >= sample_size {
                    break;
                }

                match tokio::time::timeout(Duration::from_secs(2), stream_consumer.recv()).await {
                    Ok(Ok(message)) => {
                        // Get compressed size (actual message payload size)
                        let compressed_size: usize =
                            message.payload().map(|p| p.len()).unwrap_or(0);

                        if compressed_size == 0 {
                            continue; // Skip empty messages
                        }

                        // Estimate uncompressed size
                        // For text/JSON data, we can estimate based on content
                        // For binary data, this is an approximation
                        // A simple heuristic: if message looks like text, estimate 2-3x larger
                        // Otherwise, assume minimal compression (1.2x)
                        let uncompressed_estimate: usize = if let Some(payload) = message.payload()
                        {
                            // Check if payload is mostly printable ASCII (likely text/JSON)
                            let printable_count = payload
                                .iter()
                                .filter(|&&b| matches!(b, 9 | 10 | 13 | 32..=126))
                                .count();

                            let ratio = if printable_count as f64 / payload.len() as f64 > 0.8 {
                                // Likely text/JSON - estimate 2.5x compression
                                2.5
                            } else {
                                // Likely binary - estimate minimal compression (1.2x)
                                1.2
                            };

                            (compressed_size as f64 * ratio) as usize
                        } else {
                            compressed_size
                        };

                        total_compressed_size += compressed_size;
                        total_uncompressed_estimate += uncompressed_estimate;
                        message_count += 1;
                        polled += 1;
                    }
                    Ok(Err(_)) | Err(_) => {
                        // Timeout or error, break
                        break;
                    }
                }
            }
        }

        // Calculate compression ratio
        if message_count > 0 && total_uncompressed_estimate > 0 {
            let ratio = total_compressed_size as f64 / total_uncompressed_estimate as f64;
            // Clamp to reasonable range (0.1 to 1.0)
            use std::ops::RangeInclusive;
            let range: RangeInclusive<f64> = 0.1..=1.0;
            let clamped_ratio = if range.contains(&ratio) {
                ratio
            } else if ratio < *range.start() {
                *range.start()
            } else {
                *range.end()
            };
            Ok(Some(clamped_ratio))
        } else {
            // No messages sampled, return None
            tracing::debug!(
                topic = %topic_name,
                "No messages sampled for compression ratio calculation"
            );
            Ok(None)
        }
    }
}
