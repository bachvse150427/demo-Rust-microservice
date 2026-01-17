//! Notifications
//!
//! Notification utilities (optional for Kafka Messaging service).
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. Notification Channels
//! - [ ] Use `usc_platform_shared::notifications::channels::*` if needed
//! - [ ] Kafka Messaging service typically doesn't send notifications directly
//! - [ ] Notifications are handled by Service-15 Notification
//! - [ ] May need to send notifications for:
//!   - Kafka cluster alerts
//!   - Schema Registry alerts
//!   - Dead letter queue alerts
//!
//! **Note**: Kafka Messaging service typically delegates notifications to Service-15.
//! This module is optional.

// Re-export specific notification symbols from shared library
pub use usc_platform_shared::notifications::{
    ChannelProvider, EmailConfig, EmailProvider, InAppConfig, InAppProvider,
    NotificationChannelService, NotificationDelivery, NotificationMessage, NotificationPriority,
    NotificationStatus, PushConfig, PushProvider, SMSConfig, SMSProvider, WebhookConfig,
    WebhookProvider,
};
