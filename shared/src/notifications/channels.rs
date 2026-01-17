//! Notification channel providers
//!
//! Trait-based channel providers cho Email, SMS, Push, In-App, và Webhook.

use crate::errors::{Error, ErrorCode, Result};
use crate::notifications::{NotificationDelivery, NotificationMessage};
use async_trait::async_trait;
use lettre::transport::smtp::authentication::Credentials;
use lettre::AsyncSmtpTransport;
use lettre::{message::Mailbox, AsyncTransport, Message, Tokio1Executor};
use std::collections::HashMap;
use std::time::Duration;
use tokio::time::timeout;
use tracing::{debug, info, warn};
use uuid::Uuid;

/// Channel provider trait
#[async_trait]
pub trait ChannelProvider: Send + Sync {
    /// Send notification
    async fn send(&self, message: &NotificationMessage) -> Result<NotificationDelivery>;

    /// Validate message
    fn validate(&self, message: &NotificationMessage) -> Result<()>;

    /// Get provider name
    fn name(&self) -> &str;

    /// Check if provider is enabled
    fn is_enabled(&self) -> bool;
}

/// Notification channel service
pub struct NotificationChannelService {
    providers: HashMap<String, Box<dyn ChannelProvider>>,
    default_channel: String,
    retry_attempts: i32,
    retry_delay: Duration,
}

impl NotificationChannelService {
    /// Create a new notification channel service
    pub fn new(default_channel: String) -> Self {
        Self {
            providers: HashMap::new(),
            default_channel,
            retry_attempts: 3,
            retry_delay: Duration::from_secs(1),
        }
    }

    /// Register a channel provider
    pub fn register_provider(&mut self, name: String, provider: Box<dyn ChannelProvider>) {
        self.providers.insert(name, provider);
    }

    /// Send notification
    pub async fn send_notification(
        &self,
        message: &NotificationMessage,
    ) -> Result<NotificationDelivery> {
        info!(
            message_id = %message.id,
            user_id = %message.user_id,
            channel = %message.channel,
            message_type = %message.message_type,
            "Sending notification"
        );

        // Validate message
        self.validate_message(message)?;

        // Get channel provider
        let channel = if message.channel.is_empty() {
            &self.default_channel
        } else {
            &message.channel
        };

        let provider = self.providers.get(channel).ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidInput,
                &format!("Unsupported channel: {}", channel),
            )
        })?;

        // Validate with provider
        provider.validate(message)?;

        // Send notification with retry
        let mut last_error = None;
        for attempt in 0..=self.retry_attempts {
            match provider.send(message).await {
                Ok(delivery) => {
                    info!(
                        message_id = %message.id,
                        delivery_id = %delivery.id,
                        status = ?delivery.status,
                        "Notification sent successfully"
                    );
                    return Ok(delivery);
                }
                Err(e) => {
                    warn!(
                        message_id = %message.id,
                        attempt = attempt + 1,
                        error = %e,
                        "Failed to send notification"
                    );
                    last_error = Some(e);
                    if attempt < self.retry_attempts {
                        tokio::time::sleep(self.retry_delay * (attempt + 1) as u32).await;
                    }
                }
            }
        }

        // All retries failed
        let error_msg = last_error
            .map(|e| e.to_string())
            .unwrap_or_else(|| "Unknown error".to_string());
        Err(Error::new(
            ErrorCode::InternalError,
            &format!(
                "Failed to send notification after {} attempts: {}",
                self.retry_attempts + 1,
                error_msg
            ),
        ))
    }

    /// Send batch notifications
    pub async fn send_batch_notifications(
        &self,
        messages: &[NotificationMessage],
    ) -> Vec<Result<NotificationDelivery>> {
        info!(count = messages.len(), "Sending batch notifications");

        let mut results = Vec::with_capacity(messages.len());
        for message in messages {
            let result = self.send_notification(message).await;
            results.push(result);
        }

        let success_count = results.iter().filter(|r| r.is_ok()).count();
        let failed_count = results.len() - success_count;

        info!(
            total_count = messages.len(),
            success_count = success_count,
            failed_count = failed_count,
            "Batch notifications completed"
        );

        results
    }

    fn validate_message(&self, message: &NotificationMessage) -> Result<()> {
        if message.id.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Message ID is required",
            ));
        }

        if message.user_id.is_empty() {
            return Err(Error::new(ErrorCode::InvalidInput, "User ID is required"));
        }

        if message.title.is_empty() && message.content.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Title or content is required",
            ));
        }

        Ok(())
    }
}

/// Email provider configuration
#[derive(Debug, Clone)]
pub struct EmailConfig {
    pub provider: String, // sendgrid, ses, smtp
    pub api_key: Option<String>,
    pub from_email: String,
    pub from_name: String,
    pub template_path: Option<String>,
    pub rate_limit_per_minute: Option<i32>,
    // SMTP configuration
    pub smtp_host: Option<String>,
    pub smtp_port: Option<u16>,
    pub smtp_username: Option<String>,
    pub smtp_password: Option<String>,
    pub smtp_use_tls: bool,
}

/// Email provider
pub struct EmailProvider {
    config: EmailConfig,
    smtp_transport: Option<AsyncSmtpTransport<Tokio1Executor>>,
}

impl EmailProvider {
    /// Create a new email provider
    pub fn new(config: EmailConfig) -> Result<Self> {
        let smtp_transport = if config.provider == "smtp"
            || config.provider == "sendgrid"
            || config.provider == "ses"
        {
            // Initialize SMTP transport based on provider
            let (host, port, username, password) = match config.provider.as_str() {
                "sendgrid" => {
                    // SendGrid SMTP
                    (
                        "smtp.sendgrid.net".to_string(),
                        587,
                        config
                            .smtp_username
                            .clone()
                            .or_else(|| config.api_key.clone()),
                        config
                            .smtp_password
                            .clone()
                            .or_else(|| config.api_key.clone()),
                    )
                }
                "ses" => {
                    // AWS SES SMTP
                    let region =
                        std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".to_string());
                    (
                        format!("email-smtp.{}.amazonaws.com", region),
                        587,
                        config
                            .smtp_username
                            .clone()
                            .or_else(|| config.api_key.clone()),
                        config
                            .smtp_password
                            .clone()
                            .or_else(|| config.api_key.clone()),
                    )
                }
                _ => {
                    // Generic SMTP
                    (
                        config
                            .smtp_host
                            .clone()
                            .unwrap_or_else(|| "localhost".to_string()),
                        config.smtp_port.unwrap_or(587),
                        config.smtp_username.clone(),
                        config.smtp_password.clone(),
                    )
                }
            };

            if let (Some(host_val), Some(user), Some(pass)) = (Some(host), username, password) {
                // Credentials::new takes ownership, so we need to clone here
                let creds = Credentials::new(user, pass);
                let transport = AsyncSmtpTransport::<Tokio1Executor>::relay(&host_val)
                    .map_err(|e| {
                        Error::new(
                            ErrorCode::InternalError,
                            &format!("Failed to create SMTP relay: {}", e),
                        )
                    })?
                    .port(port)
                    .credentials(creds)
                    .build();

                Some(transport)
            } else {
                None
            }
        } else {
            None
        };

        Ok(Self {
            config,
            smtp_transport,
        })
    }

    fn validate_email_message(&self, message: &NotificationMessage) -> Result<()> {
        if message.recipient.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Recipient email is required",
            ));
        }

        if message.subject.is_none() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Email subject is required",
            ));
        }

        if message.content.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Email content is required",
            ));
        }

        // Basic email validation
        if !self.is_valid_email(&message.recipient) {
            return Err(Error::new(
                ErrorCode::ValidationError,
                "Invalid email format",
            ));
        }

        Ok(())
    }

    fn is_valid_email(&self, email: &str) -> bool {
        if email.len() < 5 {
            return false;
        }

        email.contains('@')
            && email.contains('.')
            && !email.starts_with('@')
            && !email.ends_with('@')
    }
}

#[async_trait]
impl ChannelProvider for EmailProvider {
    async fn send(&self, message: &NotificationMessage) -> Result<NotificationDelivery> {
        self.validate_email_message(message)?;

        info!(
            to = %message.recipient,
            subject = ?message.subject,
            provider = %self.config.provider,
            "Sending email"
        );

        // Build email message
        let from_email = format!("{} <{}>", self.config.from_name, self.config.from_email)
            .parse::<Mailbox>()
            .map_err(|e| {
                Error::new(
                    ErrorCode::InvalidInput,
                    &format!("Invalid from email: {}", e),
                )
            })?;

        let to_email = message.recipient.parse::<Mailbox>().map_err(|e| {
            Error::new(
                ErrorCode::InvalidInput,
                &format!("Invalid recipient email: {}", e),
            )
        })?;

        let subject = message
            .subject
            .as_ref()
            .ok_or_else(|| Error::new(ErrorCode::InvalidInput, "Email subject is required"))?;

        let email = Message::builder()
            .from(from_email)
            .to(to_email)
            .subject(subject)
            .body(message.content.clone())
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to build email: {}", e),
                )
            })?;

        // Send email based on provider
        let provider_id = match self.config.provider.as_str() {
            "smtp" | "sendgrid" | "ses" => {
                // Use SMTP transport
                if let Some(ref transport) = self.smtp_transport {
                    transport.send(email).await.map_err(|e| {
                        Error::new(
                            ErrorCode::InternalError,
                            &format!("Failed to send email via SMTP: {}", e),
                        )
                    })?;

                    format!("{}-{}", self.config.provider, Uuid::new_v4())
                } else {
                    return Err(Error::new(
                        ErrorCode::InternalError,
                        "SMTP transport not configured. Please provide smtp_host, smtp_username, and smtp_password",
                    ));
                }
            }
            _ => {
                // For other providers, use REST API (to be implemented)
                return Err(Error::new(
                    ErrorCode::InvalidInput,
                    &format!(
                        "Provider '{}' not yet implemented. Supported: smtp, sendgrid, ses",
                        self.config.provider
                    ),
                ));
            }
        };

        let delivery = NotificationDelivery::new(message.id.clone(), "email".to_string())
            .mark_sent(Some(provider_id));

        info!(
            message_id = %message.id,
            to = %message.recipient,
            provider = %self.config.provider,
            "Email sent successfully"
        );

        Ok(delivery)
    }

    fn validate(&self, message: &NotificationMessage) -> Result<()> {
        self.validate_email_message(message)
    }

    fn name(&self) -> &str {
        "email"
    }

    fn is_enabled(&self) -> bool {
        self.config.api_key.is_some() || self.config.provider == "smtp"
    }
}

/// SMS provider configuration
#[derive(Debug, Clone)]
pub struct SMSConfig {
    pub provider: String, // twilio, sns
    pub api_key: Option<String>,
    pub from_phone: Option<String>,
    pub rate_limit_per_minute: Option<i32>,
}

/// SMS provider
pub struct SMSProvider {
    config: SMSConfig,
}

impl SMSProvider {
    /// Create a new SMS provider
    pub fn new(config: SMSConfig) -> Self {
        Self { config }
    }
}

#[async_trait]
impl ChannelProvider for SMSProvider {
    async fn send(&self, message: &NotificationMessage) -> Result<NotificationDelivery> {
        debug!(
            to = %message.recipient,
            provider = %self.config.provider,
            "Sending SMS"
        );

        tokio::time::sleep(Duration::from_millis(30)).await;

        let delivery = NotificationDelivery::new(message.id.clone(), "sms".to_string())
            .mark_sent(Some(format!("{}-{}", self.config.provider, Uuid::new_v4())));

        Ok(delivery)
    }

    fn validate(&self, _message: &NotificationMessage) -> Result<()> {
        Ok(())
    }

    fn name(&self) -> &str {
        "sms"
    }

    fn is_enabled(&self) -> bool {
        self.config.api_key.is_some()
    }
}

/// Push provider configuration
#[derive(Debug, Clone)]
pub struct PushConfig {
    pub firebase_config: Option<HashMap<String, String>>,
    pub apns_config: Option<HashMap<String, String>>,
    pub webpush_config: Option<HashMap<String, String>>,
}

/// Push notification provider
pub struct PushProvider {
    config: PushConfig,
}

impl PushProvider {
    /// Create a new push provider
    pub fn new(config: PushConfig) -> Self {
        Self { config }
    }
}

#[async_trait]
impl ChannelProvider for PushProvider {
    async fn send(&self, message: &NotificationMessage) -> Result<NotificationDelivery> {
        debug!(
            user_id = %message.user_id,
            "Sending push notification"
        );

        tokio::time::sleep(Duration::from_millis(20)).await;

        let delivery = NotificationDelivery::new(message.id.clone(), "push".to_string())
            .mark_sent(Some(Uuid::new_v4().to_string()));

        Ok(delivery)
    }

    fn validate(&self, _message: &NotificationMessage) -> Result<()> {
        Ok(())
    }

    fn name(&self) -> &str {
        "push"
    }

    fn is_enabled(&self) -> bool {
        self.config.firebase_config.is_some()
            || self.config.apns_config.is_some()
            || self.config.webpush_config.is_some()
    }
}

/// In-App provider configuration
#[derive(Debug, Clone)]
pub struct InAppConfig {
    pub scylladb_nodes: Option<Vec<String>>, // ScyllaDB nodes (e.g., ["scylladb:9042"])
    pub scylladb_keyspace: Option<String>,   // ScyllaDB keyspace name
    pub table_name: String,
    pub ttl_hours: i32,
}

/// In-App notification provider
pub struct InAppProvider {
    config: InAppConfig,
}

impl InAppProvider {
    /// Create a new in-app provider
    pub fn new(config: InAppConfig) -> Self {
        Self { config }
    }
}

#[async_trait]
impl ChannelProvider for InAppProvider {
    async fn send(&self, message: &NotificationMessage) -> Result<NotificationDelivery> {
        debug!(
            user_id = %message.user_id,
            "Sending in-app notification"
        );

        // In production, store in database
        tokio::time::sleep(Duration::from_millis(10)).await;

        let delivery =
            NotificationDelivery::new(message.id.clone(), "in_app".to_string()).mark_sent(None);

        Ok(delivery)
    }

    fn validate(&self, _message: &NotificationMessage) -> Result<()> {
        Ok(())
    }

    fn name(&self) -> &str {
        "in_app"
    }

    fn is_enabled(&self) -> bool {
        self.config.scylladb_nodes.is_some()
    }
}

/// Webhook provider configuration
#[derive(Debug, Clone)]
pub struct WebhookConfig {
    pub timeout: Duration,
    pub retry_count: i32,
    pub retry_delay: Duration,
    pub secret_key: Option<String>,
}

/// Webhook provider
pub struct WebhookProvider {
    config: WebhookConfig,
    client: reqwest::Client,
}

impl WebhookProvider {
    /// Create a new webhook provider
    pub fn new(config: WebhookConfig) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(config.timeout)
            .build()
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create HTTP client: {}", e),
                )
            })?;

        Ok(Self { config, client })
    }
}

#[async_trait]
impl ChannelProvider for WebhookProvider {
    async fn send(&self, message: &NotificationMessage) -> Result<NotificationDelivery> {
        debug!(
            recipient = %message.recipient,
            "Sending webhook notification"
        );

        // In production, send HTTP POST to webhook URL
        let _response = timeout(
            self.config.timeout,
            self.client.post(&message.recipient).json(message).send(),
        )
        .await
        .map_err(|_| Error::new(ErrorCode::Timeout, "Webhook timeout"))?
        .map_err(|e| Error::new(ErrorCode::InternalError, &format!("Webhook failed: {}", e)))?;

        let delivery = NotificationDelivery::new(message.id.clone(), "webhook".to_string())
            .mark_sent(Some(Uuid::new_v4().to_string()));

        Ok(delivery)
    }

    fn validate(&self, message: &NotificationMessage) -> Result<()> {
        if message.recipient.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Webhook URL is required",
            ));
        }

        // Basic URL validation
        if !message.recipient.starts_with("http://") && !message.recipient.starts_with("https://") {
            return Err(Error::new(
                ErrorCode::ValidationError,
                "Invalid webhook URL",
            ));
        }

        Ok(())
    }

    fn name(&self) -> &str {
        "webhook"
    }

    fn is_enabled(&self) -> bool {
        true
    }
}
