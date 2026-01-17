//! Stripe Payment Gateway Client
//!
//! Stripe REST API client wrapper for payment processing.
//!
//! Uses Stripe REST API (not SDK) for maximum control and compatibility.

use crate::errors::{Error, ErrorCode, Result};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::time::Duration;
use tokio::time::timeout;
use tracing::info;

/// Stripe client configuration
#[derive(Debug, Clone)]
pub struct StripeConfig {
    pub secret_key: String,
    pub publishable_key: Option<String>,
    pub webhook_secret: Option<String>,
    pub timeout: Duration,
    pub api_version: String,
}

impl Default for StripeConfig {
    fn default() -> Self {
        Self {
            secret_key: String::new(),
            publishable_key: None,
            webhook_secret: None,
            timeout: Duration::from_secs(30),
            api_version: "2024-11-20.acacia".to_string(),
        }
    }
}

/// Stripe client
pub struct StripeClient {
    config: StripeConfig,
    client: reqwest::Client,
    base_url: String,
}

/// Payment intent status
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PaymentIntentStatus {
    RequiresPaymentMethod,
    RequiresConfirmation,
    RequiresAction,
    Processing,
    RequiresCapture,
    Canceled,
    Succeeded,
}

/// Payment intent
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaymentIntent {
    pub id: String,
    pub amount: u64,
    pub currency: String,
    pub status: PaymentIntentStatus,
    pub client_secret: Option<String>,
    pub payment_method: Option<String>,
    pub customer: Option<String>,
}

/// Payment method
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaymentMethod {
    pub id: String,
    #[serde(rename = "type")]
    pub type_: String,
    pub card: Option<CardDetails>,
}

/// Card details
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CardDetails {
    pub brand: String,
    pub last4: String,
    pub exp_month: u32,
    pub exp_year: u32,
}

/// Customer
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Customer {
    pub id: String,
    pub email: Option<String>,
    pub name: Option<String>,
}

/// Refund (Stripe)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StripeRefund {
    pub id: String,
    pub amount: u64,
    pub currency: String,
    pub status: String,
}

impl StripeClient {
    /// Create new Stripe client
    pub fn new(config: StripeConfig) -> Result<Self> {
        if config.secret_key.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Stripe secret key is required",
            ));
        }

        if !config.secret_key.starts_with("sk_") {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Invalid Stripe secret key format",
            ));
        }

        let client = reqwest::Client::builder()
            .timeout(config.timeout)
            .build()
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create HTTP client: {}", e),
                )
            })?;

        Ok(Self {
            config,
            client,
            base_url: "https://api.stripe.com/v1".to_string(),
        })
    }

    /// Create payment intent
    pub async fn create_payment_intent(
        &self,
        amount: u64,
        currency: &str,
        payment_method_id: Option<&str>,
        customer_id: Option<&str>,
    ) -> Result<PaymentIntent> {
        let mut params = vec![
            ("amount", amount.to_string()),
            ("currency", currency.to_string()),
        ];

        if let Some(pm_id) = payment_method_id {
            params.push(("payment_method", pm_id.to_string()));
        }

        if let Some(cust_id) = customer_id {
            params.push(("customer", cust_id.to_string()));
        }

        let response = timeout(
            self.config.timeout,
            self.client
                .post(format!("{}/payment_intents", self.base_url))
                .basic_auth(&self.config.secret_key, Some(""))
                .form(&params)
                .send(),
        )
        .await
        .map_err(|e| Error::new(ErrorCode::Timeout, &format!("Request timeout: {}", e)))?
        .map_err(|e| Error::new(ErrorCode::InternalError, &format!("HTTP error: {}", e)))?;

        if !response.status().is_success() {
            let status = response.status();
            let error_text = response.text().await.unwrap_or_default();
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("Stripe API error ({}): {}", status, error_text),
            ));
        }

        let payment_intent: PaymentIntent = response.json().await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to parse response: {}", e),
            )
        })?;

        info!("Created payment intent: {}", payment_intent.id);
        Ok(payment_intent)
    }

    /// Confirm payment intent
    pub async fn confirm_payment(&self, payment_intent_id: &str) -> Result<PaymentIntent> {
        let response = timeout(
            self.config.timeout,
            self.client
                .post(format!(
                    "{}/payment_intents/{}/confirm",
                    self.base_url, payment_intent_id
                ))
                .basic_auth(&self.config.secret_key, Some(""))
                .send(),
        )
        .await
        .map_err(|e| Error::new(ErrorCode::Timeout, &format!("Request timeout: {}", e)))?
        .map_err(|e| Error::new(ErrorCode::InternalError, &format!("HTTP error: {}", e)))?;

        if !response.status().is_success() {
            let status = response.status();
            let error_text = response.text().await.unwrap_or_default();
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("Stripe API error ({}): {}", status, error_text),
            ));
        }

        let payment_intent: PaymentIntent = response.json().await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to parse response: {}", e),
            )
        })?;

        info!("Confirmed payment intent: {}", payment_intent_id);
        Ok(payment_intent)
    }

    /// Refund payment
    /// Note: Requires charge ID from payment intent. In production, extract from payment_intent.charges.data[0].id
    pub async fn refund_payment(
        &self,
        charge_id: &str,
        amount: Option<u64>,
    ) -> Result<StripeRefund> {
        let mut params = vec![];
        if let Some(amt) = amount {
            params.push(("amount", amt.to_string()));
        }

        let response = timeout(
            self.config.timeout,
            self.client
                .post(format!("{}/charges/{}/refunds", self.base_url, charge_id))
                .basic_auth(&self.config.secret_key, Some(""))
                .form(&params)
                .send(),
        )
        .await
        .map_err(|e| Error::new(ErrorCode::Timeout, &format!("Request timeout: {}", e)))?
        .map_err(|e| Error::new(ErrorCode::InternalError, &format!("HTTP error: {}", e)))?;

        if !response.status().is_success() {
            let status = response.status();
            let error_text = response.text().await.unwrap_or_default();
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("Stripe API error ({}): {}", status, error_text),
            ));
        }

        let refund: StripeRefund = response.json().await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to parse response: {}", e),
            )
        })?;

        info!("Refunded payment: {}", refund.id);
        Ok(refund)
    }

    /// Get payment intent
    pub async fn get_payment_intent(&self, payment_intent_id: &str) -> Result<PaymentIntent> {
        let response = timeout(
            self.config.timeout,
            self.client
                .get(format!(
                    "{}/payment_intents/{}",
                    self.base_url, payment_intent_id
                ))
                .basic_auth(&self.config.secret_key, Some(""))
                .send(),
        )
        .await
        .map_err(|e| Error::new(ErrorCode::Timeout, &format!("Request timeout: {}", e)))?
        .map_err(|e| Error::new(ErrorCode::InternalError, &format!("HTTP error: {}", e)))?;

        if !response.status().is_success() {
            let status = response.status();
            let error_text = response.text().await.unwrap_or_default();
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("Stripe API error ({}): {}", status, error_text),
            ));
        }

        let payment_intent: PaymentIntent = response.json().await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to parse response: {}", e),
            )
        })?;

        Ok(payment_intent)
    }

    /// Create customer
    pub async fn create_customer(
        &self,
        email: Option<&str>,
        name: Option<&str>,
    ) -> Result<Customer> {
        let mut params = vec![];
        if let Some(e) = email {
            params.push(("email", e.to_string()));
        }
        if let Some(n) = name {
            params.push(("name", n.to_string()));
        }

        let response = timeout(
            self.config.timeout,
            self.client
                .post(format!("{}/customers", self.base_url))
                .basic_auth(&self.config.secret_key, Some(""))
                .form(&params)
                .send(),
        )
        .await
        .map_err(|e| Error::new(ErrorCode::Timeout, &format!("Request timeout: {}", e)))?
        .map_err(|e| Error::new(ErrorCode::InternalError, &format!("HTTP error: {}", e)))?;

        if !response.status().is_success() {
            let status = response.status();
            let error_text = response.text().await.unwrap_or_default();
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("Stripe API error ({}): {}", status, error_text),
            ));
        }

        let customer: Customer = response.json().await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to parse response: {}", e),
            )
        })?;

        info!("Created customer: {}", customer.id);
        Ok(customer)
    }

    /// Verify webhook signature
    #[allow(unused_variables)]
    pub fn verify_webhook_signature(
        &self,
        payload: &[u8],
        signature: &str,
        timestamp: Option<u64>,
    ) -> Result<bool> {
        let webhook_secret =
            self.config.webhook_secret.as_ref().ok_or_else(|| {
                Error::new(ErrorCode::InvalidInput, "Webhook secret not configured")
            })?;

        // Stripe webhook signature verification
        // Format: timestamp,signature
        let parts: Vec<&str> = signature.split(',').collect();
        if parts.len() != 2 {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Invalid signature format",
            ));
        }

        let sig_timestamp = parts[0]
            .parse::<u64>()
            .map_err(|_| Error::new(ErrorCode::InvalidInput, "Invalid timestamp"))?;
        let sig_value = parts[1];

        // Verify timestamp (prevent replay attacks)
        if let Some(ts) = timestamp {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            if (now as i64 - sig_timestamp as i64).abs() > 300 {
                return Err(Error::new(
                    ErrorCode::InvalidInput,
                    "Signature timestamp too old",
                ));
            }
        }

        // Verify signature using HMAC SHA256
        type HmacSha256 = Hmac<Sha256>;

        let mut mac = HmacSha256::new_from_slice(webhook_secret.as_bytes()).map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to create HMAC: {}", e),
            )
        })?;
        mac.update(format!("{}.{}", sig_timestamp, String::from_utf8_lossy(payload)).as_bytes());
        let expected_sig = hex::encode(mac.finalize().into_bytes());

        Ok(expected_sig == sig_value)
    }
}
