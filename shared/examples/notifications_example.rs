//! Example: Notifications Channels
//!
//! Chạy: cargo run --example notifications_example

use chrono::Utc;
use tracing::info;
use usc_platform_shared::notifications::{
    NotificationChannelService, NotificationDelivery, NotificationMessage, NotificationPriority,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    info!("📧 Notifications Example");

    // 1. Create notification message
    let message = NotificationMessage::new(
        "msg-001".to_string(),
        "user-123".to_string(),
        "email".to_string(),
        "Welcome!".to_string(),
        "Thank you for joining us.".to_string(),
        "user@example.com".to_string(),
    )
    .with_subject("Welcome to USC Platform".to_string())
    .with_priority(NotificationPriority::High)
    .with_scheduled_at(Utc::now())
    .with_data(
        "template_id".to_string(),
        serde_json::json!("welcome-email"),
    );

    info!("Created message: {}", message.id);
    info!("Message type: {}", message.message_type);
    info!("Priority: {:?}", message.priority);

    // 2. Create delivery tracking
    let delivery = NotificationDelivery::new(message.id.clone(), "email".to_string())
        .mark_sent(Some("sendgrid-123".to_string()));

    info!("Delivery ID: {}", delivery.id);
    info!("Status: {:?}", delivery.status);
    info!("Provider ID: {:?}", delivery.provider_id);

    // 3. Create notification service
    let _service = NotificationChannelService::new("email".to_string());
    info!("Notification service created");

    // 4. Serialize/Deserialize
    let json = serde_json::to_string_pretty(&message)?;
    info!("Message JSON:\n{}", json);

    Ok(())
}
