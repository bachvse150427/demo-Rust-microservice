//! Unit tests for notifications modules

use chrono::Utc;
use usc_platform_shared::notifications::{
    NotificationDelivery, NotificationMessage, NotificationPriority, NotificationStatus,
};

#[test]
fn test_notification_delivery_new() {
    let delivery = NotificationDelivery::new("msg-1".to_string(), "email".to_string());

    assert_eq!(delivery.message_id, "msg-1");
    assert_eq!(delivery.channel, "email");
    assert_eq!(delivery.status, NotificationStatus::Pending);
    assert!(delivery.provider_id.is_none());
    assert!(delivery.error_message.is_none());
    assert!(delivery.sent_at.is_none());
    assert!(delivery.delivered_at.is_none());
    assert_eq!(delivery.retry_count, 0);
    assert!(!delivery.id.is_empty());
}

#[test]
fn test_notification_delivery_mark_sent() {
    let delivery = NotificationDelivery::new("msg-1".to_string(), "email".to_string())
        .mark_sent(Some("provider-123".to_string()));

    assert_eq!(delivery.status, NotificationStatus::Sent);
    assert_eq!(delivery.provider_id, Some("provider-123".to_string()));
    assert!(delivery.sent_at.is_some());
}

#[test]
fn test_notification_delivery_mark_delivered() {
    let delivery = NotificationDelivery::new("msg-1".to_string(), "email".to_string())
        .mark_sent(Some("provider-123".to_string()))
        .mark_delivered();

    assert_eq!(delivery.status, NotificationStatus::Delivered);
    assert!(delivery.delivered_at.is_some());
}

#[test]
fn test_notification_delivery_mark_failed() {
    let delivery = NotificationDelivery::new("msg-1".to_string(), "email".to_string())
        .mark_failed("Network error".to_string());

    assert_eq!(delivery.status, NotificationStatus::Failed);
    assert_eq!(delivery.error_message, Some("Network error".to_string()));
    assert_eq!(delivery.retry_count, 1);
}

#[test]
fn test_notification_delivery_increment_retry() {
    let delivery = NotificationDelivery::new("msg-1".to_string(), "email".to_string())
        .increment_retry()
        .increment_retry();

    assert_eq!(delivery.retry_count, 2);
}

#[test]
fn test_notification_status_default() {
    assert_eq!(NotificationStatus::default(), NotificationStatus::Pending);
}

#[test]
fn test_notification_delivery_serialization() {
    let delivery = NotificationDelivery::new("msg-1".to_string(), "email".to_string())
        .mark_sent(Some("provider-123".to_string()));

    let json = serde_json::to_string(&delivery).unwrap();
    let deserialized: NotificationDelivery = serde_json::from_str(&json).unwrap();

    assert_eq!(delivery.message_id, deserialized.message_id);
    assert_eq!(delivery.channel, deserialized.channel);
    assert_eq!(delivery.status, deserialized.status);
}

#[test]
fn test_notification_message_new() {
    let message = NotificationMessage::new(
        "msg-1".to_string(),
        "user-1".to_string(),
        "email".to_string(),
        "Test Title".to_string(),
        "Test Content".to_string(),
        "user@example.com".to_string(),
    );

    assert_eq!(message.id, "msg-1");
    assert_eq!(message.user_id, "user-1");
    assert_eq!(message.channel, "email");
    assert_eq!(message.title, "Test Title");
    assert_eq!(message.content, "Test Content");
    assert_eq!(message.recipient, "user@example.com");
    assert_eq!(message.message_type, "notification");
    assert_eq!(message.priority, NotificationPriority::Normal);
    assert!(message.subject.is_none());
    assert!(message.data.is_empty());
}

#[test]
fn test_notification_message_with_type() {
    let message = NotificationMessage::new(
        "msg-1".to_string(),
        "user-1".to_string(),
        "email".to_string(),
        "Test".to_string(),
        "Content".to_string(),
        "user@example.com".to_string(),
    )
    .with_type("alert".to_string());

    assert_eq!(message.message_type, "alert");
}

#[test]
fn test_notification_message_with_subject() {
    let message = NotificationMessage::new(
        "msg-1".to_string(),
        "user-1".to_string(),
        "email".to_string(),
        "Test".to_string(),
        "Content".to_string(),
        "user@example.com".to_string(),
    )
    .with_subject("Test Subject".to_string());

    assert_eq!(message.subject, Some("Test Subject".to_string()));
}

#[test]
fn test_notification_message_with_priority() {
    let message = NotificationMessage::new(
        "msg-1".to_string(),
        "user-1".to_string(),
        "email".to_string(),
        "Test".to_string(),
        "Content".to_string(),
        "user@example.com".to_string(),
    )
    .with_priority(NotificationPriority::High);

    assert_eq!(message.priority, NotificationPriority::High);
}

#[test]
fn test_notification_message_with_data() {
    let message = NotificationMessage::new(
        "msg-1".to_string(),
        "user-1".to_string(),
        "email".to_string(),
        "Test".to_string(),
        "Content".to_string(),
        "user@example.com".to_string(),
    )
    .with_data("key1".to_string(), serde_json::json!("value1"));

    assert_eq!(message.data.get("key1"), Some(&serde_json::json!("value1")));
}

#[test]
fn test_notification_message_with_scheduled_at() {
    let scheduled = Utc::now();
    let message = NotificationMessage::new(
        "msg-1".to_string(),
        "user-1".to_string(),
        "email".to_string(),
        "Test".to_string(),
        "Content".to_string(),
        "user@example.com".to_string(),
    )
    .with_scheduled_at(scheduled);

    assert_eq!(message.scheduled_at, Some(scheduled));
}

#[test]
fn test_notification_message_with_expires_at() {
    let expires = Utc::now();
    let message = NotificationMessage::new(
        "msg-1".to_string(),
        "user-1".to_string(),
        "email".to_string(),
        "Test".to_string(),
        "Content".to_string(),
        "user@example.com".to_string(),
    )
    .with_expires_at(expires);

    assert_eq!(message.expires_at, Some(expires));
}

#[test]
fn test_notification_priority_default() {
    assert_eq!(
        NotificationPriority::default(),
        NotificationPriority::Normal
    );
}

#[test]
fn test_notification_message_serialization() {
    let message = NotificationMessage::new(
        "msg-1".to_string(),
        "user-1".to_string(),
        "email".to_string(),
        "Test Title".to_string(),
        "Test Content".to_string(),
        "user@example.com".to_string(),
    )
    .with_subject("Test Subject".to_string())
    .with_priority(NotificationPriority::High);

    let json = serde_json::to_string(&message).unwrap();
    let deserialized: NotificationMessage = serde_json::from_str(&json).unwrap();

    assert_eq!(message.id, deserialized.id);
    assert_eq!(message.title, deserialized.title);
    assert_eq!(message.priority, deserialized.priority);
}
