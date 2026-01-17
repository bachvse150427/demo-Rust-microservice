//! Notification delivery tracking
//!
//! Tracks delivery status và retry logic.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Notification delivery status
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum NotificationStatus {
    #[default]
    Pending,
    Sent,
    Delivered,
    Failed,
}

/// Notification delivery record
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NotificationDelivery {
    pub id: String,
    pub message_id: String,
    pub channel: String,
    pub status: NotificationStatus,
    pub provider_id: Option<String>,
    pub error_message: Option<String>,
    pub sent_at: Option<DateTime<Utc>>,
    pub delivered_at: Option<DateTime<Utc>>,
    pub retry_count: i32,
}

impl NotificationDelivery {
    /// Create a new delivery record
    pub fn new(message_id: String, channel: String) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            message_id,
            channel,
            status: NotificationStatus::Pending,
            provider_id: None,
            error_message: None,
            sent_at: None,
            delivered_at: None,
            retry_count: 0,
        }
    }

    /// Mark as sent
    pub fn mark_sent(mut self, provider_id: Option<String>) -> Self {
        self.status = NotificationStatus::Sent;
        self.provider_id = provider_id;
        self.sent_at = Some(Utc::now());
        self
    }

    /// Mark as delivered
    pub fn mark_delivered(mut self) -> Self {
        self.status = NotificationStatus::Delivered;
        self.delivered_at = Some(Utc::now());
        self
    }

    /// Mark as failed
    pub fn mark_failed(mut self, error_message: String) -> Self {
        self.status = NotificationStatus::Failed;
        self.error_message = Some(error_message);
        self.retry_count += 1;
        self
    }

    /// Increment retry count
    pub fn increment_retry(mut self) -> Self {
        self.retry_count += 1;
        self
    }
}
