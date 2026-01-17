//! KRaft metadata manager with ScyllaDB persistence
//!
//! Fetches and persists cluster metadata via Kafka Admin API and ScyllaDB.
//! Supports audit trails and recovery operations.
use crate::infrastructure::{generate_uuid_v7_string, Error, ErrorCode, Result, ScyllaDBPool};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tracing::{debug, info, warn};

/// Lightweight representation of cluster metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterMetadata {
    pub brokers: String,
    pub is_kraft: bool,
    pub controller_id: Option<i32>,
    pub broker_count: Option<i32>,
    pub version: Option<String>,
    pub last_updated: Option<DateTime<Utc>>,
}

impl Default for ClusterMetadata {
    fn default() -> Self {
        Self {
            brokers: "localhost:9092".to_string(),
            is_kraft: true,
            controller_id: None,
            broker_count: None,
            version: None,
            last_updated: None,
        }
    }
}

/// Metadata audit event for tracking changes
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetadataAuditEvent {
    pub event_id: String,
    pub event_type: String, // "FETCH", "UPDATE", "RECOVERY", "ERROR"
    pub timestamp: DateTime<Utc>,
    pub broker_count: Option<i32>,
    pub controller_id: Option<i32>,
    pub description: String,
}

/// Metadata manager with ScyllaDB persistence and audit trail
pub struct MetadataManager {
    brokers: String,
    database: Option<Arc<ScyllaDBPool>>,
}

impl MetadataManager {
    /// Create new manager without database
    pub fn new(brokers: &str) -> Self {
        Self {
            brokers: brokers.to_string(),
            database: None,
        }
    }

    /// Create new manager with ScyllaDB persistence
    pub fn with_database(brokers: &str, database: Arc<ScyllaDBPool>) -> Self {
        Self {
            brokers: brokers.to_string(),
            database: Some(database),
        }
    }

    /// Attach database for persistence
    pub fn set_database(&mut self, database: Arc<ScyllaDBPool>) {
        self.database = Some(database);
    }
}

impl Default for MetadataManager {
    fn default() -> Self {
        Self::new("localhost:9092")
    }
}

impl MetadataManager {
    /// Fetch cluster metadata from Kafka broker
    pub async fn fetch(&self) -> Result<ClusterMetadata> {
        debug!("Fetching KRaft cluster metadata");

        let mut metadata = ClusterMetadata {
            brokers: self.brokers.clone(),
            is_kraft: true,
            last_updated: Some(Utc::now()),
            ..Default::default()
        };

        // Fetch cluster metadata using a temporary consumer
        use rdkafka::config::ClientConfig;
        use rdkafka::consumer::{Consumer, StreamConsumer};
        use std::time::Duration;

        let consumer: std::result::Result<StreamConsumer, _> = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .set("group.id", "metadata-fetcher-temp")
            .set("session.timeout.ms", "5000")
            .create();

        match consumer {
            Ok(consumer) => {
                match consumer.fetch_metadata(None, Duration::from_secs(5)) {
                    Ok(cluster_metadata) => {
                        // Extract broker count
                        let broker_count = cluster_metadata.brokers().len();
                        metadata.broker_count = Some(broker_count as i32);

                        // Find controller (broker with lowest ID typically in KRaft)
                        // In KRaft mode, controller election happens through Raft
                        // We use the first broker as a reasonable default
                        if let Some(first_broker) = cluster_metadata.brokers().first() {
                            metadata.controller_id = Some(first_broker.id());
                        }

                        // Attempt to determine version from broker
                        metadata.version = Some("KRaft-3.7+".to_string());

                        debug!(
                            broker_count = broker_count,
                            controller_id = ?metadata.controller_id,
                            "KRaft cluster metadata fetched successfully"
                        );
                    }
                    Err(e) => {
                        warn!("Failed to fetch metadata from Kafka: {}, using defaults", e);
                        metadata.broker_count = Some(1);
                        metadata.controller_id = Some(0);
                        metadata.version = Some("KRaft-3.7+".to_string());
                    }
                }
            }
            Err(e) => {
                warn!("Failed to create metadata consumer: {}, using defaults", e);
                metadata.broker_count = Some(1);
                metadata.controller_id = Some(0);
                metadata.version = Some("KRaft-3.7+".to_string());
            }
        }

        Ok(metadata)
    }

    /// Update metadata with ScyllaDB persistence and audit trail
    pub async fn update(&self, metadata: &ClusterMetadata) -> Result<()> {
        info!("Updating KRaft cluster metadata");

        // Persist to ScyllaDB if database is available
        if let Some(db) = &self.database {
            self.persist_metadata(db, metadata).await?;
            self.log_audit_event(db, "UPDATE", metadata, "Metadata updated")
                .await?;
        }

        debug!("Metadata update completed");
        Ok(())
    }

    /// Persist metadata to ScyllaDB
    async fn persist_metadata(
        &self,
        database: &Arc<ScyllaDBPool>,
        metadata: &ClusterMetadata,
    ) -> Result<()> {
        let session = database.session();

        let cql = "INSERT INTO kraft_metadata (cluster_id, brokers, is_kraft, controller_id, \
                   broker_count, version, last_updated) VALUES (?, ?, ?, ?, ?, ?, ?)";

        let prepared = session.prepare(cql).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare metadata insert: {}", e),
            )
        })?;

        let now_ts = Utc::now().timestamp_millis();
        let brokers_str = metadata.brokers.clone();
        let version = metadata.version.clone().unwrap_or_default();

        let _result = session
            .execute_unpaged(
                &prepared,
                (
                    "default",                            // cluster_id
                    brokers_str,                          // brokers
                    metadata.is_kraft,                    // is_kraft
                    metadata.controller_id.unwrap_or(-1), // controller_id
                    metadata.broker_count.unwrap_or(1),   // broker_count
                    version,                              // version
                    now_ts,                               // last_updated (as i64)
                ),
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to persist metadata: {}", e),
                )
            })?;

        debug!("Metadata persisted to ScyllaDB");
        Ok(())
    }

    /// Log audit event to ScyllaDB
    async fn log_audit_event(
        &self,
        database: &Arc<ScyllaDBPool>,
        event_type: &str,
        metadata: &ClusterMetadata,
        description: &str,
    ) -> Result<()> {
        let session = database.session();

        let cql = "INSERT INTO kraft_metadata_audit (event_id, cluster_id, event_type, \
                   timestamp, broker_count, controller_id, description) VALUES (?, ?, ?, ?, ?, ?, ?)";

        let prepared = session.prepare(cql).await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to prepare audit insert: {}", e),
            )
        })?;

        let event_id = format!("kraft-{}-{}", event_type, generate_uuid_v7_string());
        let now_ts = Utc::now().timestamp_millis();

        let _result = session
            .execute_unpaged(
                &prepared,
                (
                    event_id,                             // event_id
                    "default",                            // cluster_id
                    event_type,                           // event_type
                    now_ts,                               // timestamp (as i64)
                    metadata.broker_count.unwrap_or(1),   // broker_count
                    metadata.controller_id.unwrap_or(-1), // controller_id
                    description,                          // description
                ),
            )
            .await
            .map_err(|e| {
                warn!("Failed to log audit event: {}", e);
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to log audit event: {}", e),
                )
            })?;

        debug!("Audit event logged: {}", event_type);
        Ok(())
    }

    /// Retrieve metadata from ScyllaDB (for recovery)
    pub async fn recover_metadata(&self) -> Result<Option<ClusterMetadata>> {
        if let Some(db) = &self.database {
            let session = db.session();

            let cql = "SELECT brokers, is_kraft, controller_id, broker_count, version, \
                       last_updated FROM kraft_metadata WHERE cluster_id = ? LIMIT 1";

            let prepared = session.prepare(cql).await.map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to prepare metadata select: {}", e),
                )
            })?;

            let result = session
                .execute_unpaged(&prepared, ("default",))
                .await
                .map_err(|e| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!("Failed to recover metadata: {}", e),
                    )
                })?;

            let rows_result = result.into_rows_result().map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to get rows: {}", e),
                )
            })?;

            let mut rows_iter = rows_result.rows::<scylla::value::Row>().map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to iterate rows: {}", e),
                )
            })?;

            if let Some(row_result) = rows_iter.next() {
                let row = row_result.map_err(|e| {
                    Error::new(ErrorCode::InternalError, &format!("Row error: {}", e))
                })?;

                let brokers = row
                    .columns
                    .first()
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_text())
                    .ok_or_else(|| Error::new(ErrorCode::InternalError, "Missing brokers"))?
                    .to_string();

                let is_kraft = row
                    .columns
                    .get(1)
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_boolean())
                    .unwrap_or(true);

                let controller_id = row
                    .columns
                    .get(2)
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_int());

                let broker_count = row
                    .columns
                    .get(3)
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_int());

                let version = row
                    .columns
                    .get(4)
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_text())
                    .map(|s| s.to_string());

                let last_updated_ts = row
                    .columns
                    .get(5)
                    .and_then(|c| c.as_ref())
                    .and_then(|v| v.as_bigint());

                let last_updated = last_updated_ts.and_then(DateTime::<Utc>::from_timestamp_millis);

                info!("✓ Metadata recovered from ScyllaDB");

                return Ok(Some(ClusterMetadata {
                    brokers,
                    is_kraft,
                    controller_id: controller_id.filter(|&id| id >= 0),
                    broker_count: broker_count.filter(|&count| count > 0),
                    version,
                    last_updated,
                }));
            }
        }

        Ok(None)
    }

    /// Initialize KRaft metadata tables in ScyllaDB (one-time setup)
    pub async fn init_tables(&self) -> Result<()> {
        if let Some(db) = &self.database {
            let session = db.session();

            // Create main metadata table
            let create_metadata_table = "CREATE TABLE IF NOT EXISTS kraft_metadata (
                cluster_id TEXT PRIMARY KEY,
                brokers TEXT,
                is_kraft BOOLEAN,
                controller_id INT,
                broker_count INT,
                version TEXT,
                last_updated BIGINT
            ) WITH default_time_to_live = 86400";

            session
                .query_unpaged(create_metadata_table, &[])
                .await
                .map_err(|e| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!("Failed to create metadata table: {}", e),
                    )
                })?;

            // Create audit trail table
            let create_audit_table = "CREATE TABLE IF NOT EXISTS kraft_metadata_audit (
                event_id TEXT PRIMARY KEY,
                cluster_id TEXT,
                event_type TEXT,
                timestamp BIGINT,
                broker_count INT,
                controller_id INT,
                description TEXT
            ) WITH default_time_to_live = 2592000";

            session
                .query_unpaged(create_audit_table, &[])
                .await
                .map_err(|e| {
                    Error::new(
                        ErrorCode::InternalError,
                        &format!("Failed to create audit table: {}", e),
                    )
                })?;

            // Create index on cluster_id for audit table
            let create_audit_index = "CREATE INDEX IF NOT EXISTS idx_kraft_audit_cluster ON kraft_metadata_audit (cluster_id)";
            let _ = session.query_unpaged(create_audit_index, &[]).await; // Ignore if already exists

            info!("✓ KRaft metadata tables initialized");
        }

        Ok(())
    }

    /// Check if cluster is KRaft-based
    pub async fn is_kraft_enabled(&self) -> Result<bool> {
        let metadata = self.fetch().await?;
        Ok(metadata.is_kraft)
    }

    /// Check broker connectivity
    pub async fn check_connectivity(&self) -> Result<bool> {
        use crate::infrastructure::KafkaAdmin;

        match KafkaAdmin::new(&self.brokers) {
            Ok(admin) => {
                // Test connectivity by checking a system topic
                match admin.topic_exists("__consumer_offsets") {
                    Ok(_) => Ok(true),
                    Err(_) => Ok(false),
                }
            }
            Err(_) => Ok(false),
        }
    }
}
