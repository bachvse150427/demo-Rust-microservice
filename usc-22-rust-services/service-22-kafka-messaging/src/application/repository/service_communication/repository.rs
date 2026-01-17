//! Service Communication Repository
//!
//! Handles message persistence in ScyllaDB.
//!
//! # UUID v7 Optimization
//! - Domain model uses Vec<u8> (16 bytes) for UUID fields
//! - DB uses BLOB for direct binary storage (no conversion overhead)
//! - Zero conversion between domain and database layers

use chrono::Utc;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, info, instrument};

use crate::application::models::service_communication::models::{
    message_priority, message_status, MessageRecord,
};
use crate::infrastructure::{
    millis_to_timestamp, prost_timestamp_to_millis, Error, ErrorCode, Result, ScyllaDBPool,
};

/// Service Communication Repository
pub struct ServiceCommunicationRepository {
    db: Arc<ScyllaDBPool>,
}

impl ServiceCommunicationRepository {
    /// Create a new repository
    pub fn new(db: Arc<ScyllaDBPool>) -> Self {
        Self { db }
    }

    /// Initialize database tables
    pub async fn init_tables(&self) -> Result<()> {
        let session = self.db.session();

        // Create main messages table (using BLOB for UUID fields - no conversion overhead)
        session
            .query_unpaged(
                "CREATE TABLE IF NOT EXISTS service_messages (
                    message_id blob PRIMARY KEY,
                    source_service text,
                    target_service text,
                    message_type text,
                    payload blob,
                    headers map<text, text>,
                    correlation_id blob,
                    priority int,
                    ttl_ms bigint,
                    require_ack boolean,
                    status text,
                    retry_count int,
                    created_at timestamp,
                    sent_at timestamp,
                    delivered_at timestamp,
                    error_message text
                )",
                &[],
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::DatabaseError,
                    &format!("create service_messages table failed: {}", e),
                )
            })?;

        // Create secondary index for target service lookups (using BLOB for UUID fields)
        session
            .query_unpaged(
                "CREATE TABLE IF NOT EXISTS service_messages_by_target (
                    target_service text,
                    created_at timestamp,
                    message_id blob,
                    source_service text,
                    message_type text,
                    payload blob,
                    headers map<text, text>,
                    correlation_id blob,
                    priority int,
                    ttl_ms bigint,
                    require_ack boolean,
                    status text,
                    retry_count int,
                    sent_at timestamp,
                    delivered_at timestamp,
                    error_message text,
                    PRIMARY KEY (target_service, created_at, message_id)
                ) WITH CLUSTERING ORDER BY (created_at DESC, message_id ASC)",
                &[],
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::DatabaseError,
                    &format!("create service_messages_by_target table failed: {}", e),
                )
            })?;

        info!("Service communication tables initialized");
        Ok(())
    }

    /// Store a message record
    #[instrument(skip(self, record), fields(message_id = ?record.message_id))]
    pub async fn store_message(&self, record: &MessageRecord) -> Result<()> {
        debug!(
            "Storing message: id={:?}, target={}",
            record.message_id, record.target_service
        );

        let session = self.db.session();
        let stmt = session
            .prepare(
                "INSERT INTO service_messages (
                    message_id, source_service, target_service, message_type,
                    payload, headers, correlation_id, priority, ttl_ms,
                    require_ack, status, retry_count, created_at, sent_at,
                    delivered_at, error_message
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("prepare store_message failed: {}", e),
                )
            })?;

        // Convert headers to a format ScyllaDB accepts
        let headers: HashMap<String, String> = record.headers.clone();

        // Convert status i32 to string for database
        let status_str = match record.status {
            s if s == message_status::PENDING => "pending",
            s if s == message_status::SENT => "sent",
            s if s == message_status::DELIVERED => "delivered",
            s if s == message_status::FAILED => "failed",
            s if s == message_status::EXPIRED => "expired",
            _ => "pending",
        };

        // Convert priority i32 to string for database
        let priority_str = match record.priority {
            p if p == message_priority::NORMAL => "normal",
            p if p == message_priority::HIGH => "high",
            p if p == message_priority::URGENT => "urgent",
            _ => "normal",
        };

        // DB uses BLOB - pass bytes directly (no conversion overhead)
        session
            .execute_unpaged(
                &stmt,
                (
                    &record.message_id,
                    &record.source_service,
                    &record.target_service,
                    &record.message_type,
                    &record.payload,
                    &headers,
                    &record.correlation_id,
                    priority_str,
                    record.ttl_ms,
                    record.require_ack,
                    status_str,
                    record.retry_count,
                    record.created_at.map(|ts| prost_timestamp_to_millis(&ts)),
                    record.sent_at.map(|ts| prost_timestamp_to_millis(&ts)),
                    record.delivered_at.map(|ts| prost_timestamp_to_millis(&ts)),
                    &record.error_message,
                ),
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::DatabaseError,
                    &format!("store message failed: {}", e),
                )
            })?;

        // Also insert into secondary index
        let stmt2 = session
            .prepare(
                "INSERT INTO service_messages_by_target (
                    target_service, created_at, message_id, source_service, message_type,
                    payload, headers, correlation_id, priority, ttl_ms,
                    require_ack, status, retry_count, sent_at, delivered_at, error_message
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("prepare store_message_secondary failed: {}", e),
                )
            })?;

        // DB uses BLOB - pass bytes directly (no conversion overhead)
        session
            .execute_unpaged(
                &stmt2,
                (
                    &record.target_service,
                    record.created_at.map(|ts| prost_timestamp_to_millis(&ts)),
                    &record.message_id,
                    &record.source_service,
                    &record.message_type,
                    &record.payload,
                    &headers,
                    &record.correlation_id,
                    priority_str,
                    record.ttl_ms,
                    record.require_ack,
                    status_str,
                    record.retry_count,
                    record.sent_at.map(|ts| prost_timestamp_to_millis(&ts)),
                    record.delivered_at.map(|ts| prost_timestamp_to_millis(&ts)),
                    &record.error_message,
                ),
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::DatabaseError,
                    &format!("store message secondary index failed: {}", e),
                )
            })?;

        debug!("Message stored successfully: id={:?}", record.message_id);
        Ok(())
    }

    /// Update message status
    ///
    /// # Arguments
    /// * `message_id` - UUID v7 as bytes (16 bytes)
    #[instrument(skip(self))]
    pub async fn update_message_status(
        &self,
        message_id: &[u8],
        status: i32,
        retry_count: i32,
        error_message: Option<String>,
    ) -> Result<()> {
        let session = self.db.session();
        let stmt = session
            .prepare(
                "UPDATE service_messages 
                 SET status = ?, sent_at = ?, delivered_at = ?, error_message = ?, retry_count = ?
                 WHERE message_id = ?",
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("prepare update_message_status failed: {}", e),
                )
            })?;

        // DB uses BLOB - pass bytes directly (no conversion overhead)
        let now = Utc::now();
        let sent_at = if status == message_status::SENT {
            Some(now.timestamp_millis())
        } else {
            None
        };
        let delivered_at = if status == message_status::DELIVERED {
            Some(now.timestamp_millis())
        } else {
            None
        };

        // Convert status i32 to string for database
        let status_str = match status {
            s if s == message_status::PENDING => "pending",
            s if s == message_status::SENT => "sent",
            s if s == message_status::DELIVERED => "delivered",
            s if s == message_status::FAILED => "failed",
            s if s == message_status::EXPIRED => "expired",
            _ => "pending",
        };

        session
            .execute_unpaged(
                &stmt,
                (
                    status_str,
                    sent_at,
                    delivered_at,
                    &error_message,
                    retry_count,
                    message_id,
                ),
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::DatabaseError,
                    &format!("update message status failed: {}", e),
                )
            })?;

        debug!(
            "Message status updated: id={:?}, status={:?}",
            message_id, status
        );
        Ok(())
    }

    /// Get message by ID
    ///
    /// # Arguments
    /// * `message_id` - UUID v7 as bytes (16 bytes)
    #[instrument(skip(self))]
    pub async fn get_message(&self, message_id: &[u8]) -> Result<Option<MessageRecord>> {
        let session = self.db.session();
        let stmt = session
            .prepare(
                "SELECT message_id, source_service, target_service, message_type,
                        payload, headers, correlation_id, priority, ttl_ms,
                        require_ack, status, retry_count, created_at, sent_at,
                        delivered_at, error_message
                 FROM service_messages
                 WHERE message_id = ?",
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("prepare get_message failed: {}", e),
                )
            })?;

        // DB uses BLOB - pass bytes directly (no conversion overhead)
        let result = session
            .execute_unpaged(&stmt, (message_id,))
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::DatabaseError,
                    &format!("get_message failed: {}", e),
                )
            })?;

        let rows_result = result.into_rows_result().map_err(|e| {
            Error::new(ErrorCode::InternalError, &format!("get rows failed: {}", e))
        })?;

        let mut rows_iter = rows_result
            .rows::<(
                Vec<u8>,                 // message_id (BLOB - direct bytes)
                String,                  // source_service
                String,                  // target_service
                String,                  // message_type
                Vec<u8>,                 // payload
                HashMap<String, String>, // headers
                Option<Vec<u8>>,         // correlation_id (BLOB - direct bytes)
                i32,                     // priority
                i64,                     // ttl_ms
                bool,                    // require_ack
                String,                  // status
                i32,                     // retry_count
                Option<i64>,             // created_at
                Option<i64>,             // sent_at
                Option<i64>,             // delivered_at
                Option<String>,          // error_message
            )>()
            .map_err(|e| {
                Error::new(ErrorCode::InternalError, &format!("row iter failed: {}", e))
            })?;

        if let Some(row_result) = rows_iter.next() {
            let row = row_result
                .map_err(|e| Error::new(ErrorCode::InternalError, &format!("row error: {}", e)))?;

            // Convert status string from DB to i32
            let status = match row.10.as_str() {
                "pending" => message_status::PENDING,
                "sent" => message_status::SENT,
                "delivered" => message_status::DELIVERED,
                "failed" => message_status::FAILED,
                "expired" => message_status::EXPIRED,
                _ => message_status::PENDING,
            };

            // Priority is already i32 in DB
            let priority = row.7;

            Ok(Some(MessageRecord {
                message_id: row.0, // Direct bytes from DB (no conversion)
                source_service: row.1,
                target_service: row.2,
                message_type: row.3,
                payload: row.4,
                headers: row.5,
                correlation_id: row.6.unwrap_or_default(), // Unwrap Option<Vec<u8>>
                priority,
                ttl_ms: row.8,
                require_ack: row.9,
                status,
                retry_count: row.11,
                created_at: row.12.map(millis_to_timestamp),
                sent_at: row.13.map(millis_to_timestamp),
                delivered_at: row.14.map(millis_to_timestamp),
                error_message: row.15.unwrap_or_default(), // Unwrap Option<String>
            }))
        } else {
            Ok(None)
        }
    }

    /// Get messages for a target service
    #[instrument(skip(self))]
    pub async fn get_messages_by_service(
        &self,
        target_service: &str,
        from_timestamp: Option<chrono::DateTime<chrono::Utc>>,
        limit: i32,
    ) -> Result<Vec<MessageRecord>> {
        let session = self.db.session();

        // Convert DateTime to timestamp milliseconds for ScyllaDB query
        let timestamp_ms = from_timestamp.map(|dt| dt.timestamp_millis()).unwrap_or(0);

        let stmt = session
            .prepare(
                "SELECT message_id, source_service, target_service, message_type,
                        payload, headers, correlation_id, priority, ttl_ms,
                        require_ack, status, retry_count, created_at, sent_at,
                        delivered_at, error_message
                 FROM service_messages_by_target
                 WHERE target_service = ? AND created_at > ?
                 LIMIT ?",
            )
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("prepare get_messages_by_service failed: {}", e),
                )
            })?;

        let result = session
            .execute_unpaged(&stmt, (target_service, timestamp_ms, limit))
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::DatabaseError,
                    &format!("get_messages_by_service failed: {}", e),
                )
            })?;

        let rows_result = result.into_rows_result().map_err(|e| {
            Error::new(ErrorCode::InternalError, &format!("get rows failed: {}", e))
        })?;

        let rows_iter = rows_result
            .rows::<(
                Vec<u8>,                 // message_id (BLOB - direct bytes)
                String,                  // source_service
                String,                  // target_service
                String,                  // message_type
                Vec<u8>,                 // payload
                HashMap<String, String>, // headers
                Option<Vec<u8>>,         // correlation_id (BLOB - direct bytes)
                i32,                     // priority
                i64,                     // ttl_ms
                bool,                    // require_ack
                String,                  // status
                i32,                     // retry_count
                Option<i64>,             // created_at
                Option<i64>,             // sent_at
                Option<i64>,             // delivered_at
                Option<String>,          // error_message
            )>()
            .map_err(|e| {
                Error::new(ErrorCode::InternalError, &format!("row iter failed: {}", e))
            })?;

        let mut records = Vec::new();
        for row_result in rows_iter {
            let row = row_result
                .map_err(|e| Error::new(ErrorCode::InternalError, &format!("row error: {}", e)))?;

            // Convert status string from DB to i32
            let status = match row.10.as_str() {
                "pending" => message_status::PENDING,
                "sent" => message_status::SENT,
                "delivered" => message_status::DELIVERED,
                "failed" => message_status::FAILED,
                "expired" => message_status::EXPIRED,
                _ => message_status::PENDING,
            };

            // Priority is already i32 in DB
            let priority = row.7;

            records.push(MessageRecord {
                message_id: row.0, // Direct bytes from DB (no conversion)
                source_service: row.1,
                target_service: row.2,
                message_type: row.3,
                payload: row.4,
                headers: row.5,
                correlation_id: row.6.unwrap_or_default(), // Unwrap Option<Vec<u8>>
                priority,
                ttl_ms: row.8,
                require_ack: row.9,
                status,
                retry_count: row.11,
                created_at: row.12.map(millis_to_timestamp),
                sent_at: row.13.map(millis_to_timestamp),
                delivered_at: row.14.map(millis_to_timestamp),
                error_message: row.15.unwrap_or_default(), // Unwrap Option<String>
            });
        }

        Ok(records)
    }
}
