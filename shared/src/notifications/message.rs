//! Notification message types
//!
//! Defines message structures và priority levels.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Notification message
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NotificationMessage {
    pub id: String,
    pub user_id: String,
    pub channel: String,
    pub message_type: String,
    pub title: String,
    pub content: String,
    pub recipient: String,
    pub subject: Option<String>,
    pub data: HashMap<String, serde_json::Value>,
    pub priority: NotificationPriority,
    pub scheduled_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

impl NotificationMessage {
    /// Create a new notification message
    pub fn new(
        id: String,
        user_id: String,
        channel: String,
        title: String,
        content: String,
        recipient: String,
    ) -> Self {
        Self {
            id,
            user_id,
            channel,
            message_type: "notification".to_string(),
            title,
            content,
            recipient,
            subject: None,
            data: HashMap::new(),
            priority: NotificationPriority::Normal,
            scheduled_at: None,
            expires_at: None,
            created_at: Utc::now(),
        }
    }

    /// Set message type
    pub fn with_type(mut self, message_type: String) -> Self {
        self.message_type = message_type;
        self
    }

    /// Set subject (for email)
    pub fn with_subject(mut self, subject: String) -> Self {
        self.subject = Some(subject);
        self
    }

    /// Set priority
    pub fn with_priority(mut self, priority: NotificationPriority) -> Self {
        self.priority = priority;
        self
    }

    /// Add data field
    pub fn with_data(mut self, key: String, value: serde_json::Value) -> Self {
        self.data.insert(key, value);
        self
    }

    /// Set scheduled time
    pub fn with_scheduled_at(mut self, scheduled_at: DateTime<Utc>) -> Self {
        self.scheduled_at = Some(scheduled_at);
        self
    }

    /// Set expiration time
    pub fn with_expires_at(mut self, expires_at: DateTime<Utc>) -> Self {
        self.expires_at = Some(expires_at);
        self
    }
}

/// Notification priority
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum NotificationPriority {
    Low,
    #[default]
    Normal,
    High,
    Urgent,
}
