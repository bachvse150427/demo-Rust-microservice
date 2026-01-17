//! PayPal Payment Gateway Client
//!
//! PayPal REST API client wrapper for payment processing.

use crate::errors::{Error, ErrorCode, Result};
use base64::{engine::general_purpose, Engine};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::timeout;
use tracing::info;

/// PayPal client configuration
#[derive(Debug, Clone)]
pub struct PayPalConfig {
    pub client_id: String,
    pub client_secret: String,
    pub mode: String, // "sandbox" or "live"
    pub timeout: Duration,
}

impl Default for PayPalConfig {
    fn default() -> Self {
        Self {
            client_id: String::new(),
            client_secret: String::new(),
            mode: "sandbox".to_string(),
            timeout: Duration::from_secs(30),
        }
    }
}

/// PayPal client
pub struct PayPalClient {
    config: PayPalConfig,
    client: reqwest::Client,
    base_url: String,
    access_token: Arc<Mutex<Option<String>>>,
    token_expires_at: Arc<Mutex<Option<std::time::SystemTime>>>,
}

/// PayPal order status
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PayPalOrderStatus {
    Created,
    Saved,
    Approved,
    Voided,
    Completed,
    PayerActionRequired,
}

/// PayPal order
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PayPalOrder {
    pub id: String,
    pub status: PayPalOrderStatus,
    pub links: Vec<PayPalLink>,
}

/// PayPal link
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PayPalLink {
    pub href: String,
    pub rel: String,
    pub method: String,
}

/// Payment capture
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaymentCapture {
    pub id: String,
    pub status: String,
    pub amount: PayPalAmount,
}

/// PayPal amount
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PayPalAmount {
    pub currency_code: String,
    pub value: String,
}

/// Refund (PayPal)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PayPalRefund {
    pub id: String,
    pub status: String,
    pub amount: PayPalAmount,
}

/// Access token response
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct AccessTokenResponse {
    access_token: String,
    token_type: String,
    expires_in: u64,
}

impl PayPalClient {
    /// Create new PayPal client
    pub fn new(config: PayPalConfig) -> Result<Self> {
        if config.client_id.is_empty() || config.client_secret.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "PayPal client ID and secret are required",
            ));
        }

        let base_url = if config.mode == "live" {
            "https://api-m.paypal.com"
        } else {
            "https://api-m.sandbox.paypal.com"
        };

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
            base_url: base_url.to_string(),
            access_token: Arc::new(Mutex::new(None)),
            token_expires_at: Arc::new(Mutex::new(None)),
        })
    }

    /// Get access token (OAuth 2.0)
    async fn get_access_token(&self) -> Result<String> {
        // Check if token is still valid
        let token_guard = self.access_token.lock().await;
        let expires_guard = self.token_expires_at.lock().await;

        if let (Some(token), Some(expires_at)) = (token_guard.as_ref(), expires_guard.as_ref()) {
            if expires_at > &std::time::SystemTime::now() {
                return Ok(token.clone());
            }
        }

        drop(token_guard);
        drop(expires_guard);

        // Request new token
        let credentials = format!("{}:{}", self.config.client_id, self.config.client_secret);
        let auth = Engine::encode(&general_purpose::STANDARD, credentials.as_bytes());

        let response = timeout(
            self.config.timeout,
            self.client
                .post(format!("{}/v1/oauth2/token", self.base_url))
                .header("Authorization", format!("Basic {}", auth))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .body("grant_type=client_credentials")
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
                &format!("PayPal API error ({}): {}", status, error_text),
            ));
        }

        let token_response: AccessTokenResponse = response.json().await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to parse response: {}", e),
            )
        })?;

        let expires_at =
            std::time::SystemTime::now() + Duration::from_secs(token_response.expires_in - 60); // Refresh 1 minute before expiry

        *self.access_token.lock().await = Some(token_response.access_token.clone());
        *self.token_expires_at.lock().await = Some(expires_at);

        Ok(token_response.access_token)
    }

    /// Create order
    pub async fn create_order(
        &self,
        amount: f64,
        currency: &str,
        return_url: &str,
        cancel_url: &str,
    ) -> Result<PayPalOrder> {
        let access_token = self.get_access_token().await?;

        let request_body = serde_json::json!({
            "intent": "CAPTURE",
            "purchase_units": [{
                "amount": {
                    "currency_code": currency,
                    "value": format!("{:.2}", amount)
                }
            }],
            "application_context": {
                "return_url": return_url,
                "cancel_url": cancel_url
            }
        });

        let response = timeout(
            self.config.timeout,
            self.client
                .post(format!("{}/v2/checkout/orders", self.base_url))
                .header("Authorization", format!("Bearer {}", access_token))
                .header("Content-Type", "application/json")
                .json(&request_body)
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
                &format!("PayPal API error ({}): {}", status, error_text),
            ));
        }

        let order: PayPalOrder = response.json().await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to parse response: {}", e),
            )
        })?;

        info!("Created PayPal order: {}", order.id);
        Ok(order)
    }

    /// Capture order
    pub async fn capture_order(&self, order_id: &str) -> Result<PaymentCapture> {
        let access_token = self.get_access_token().await?;

        let response = timeout(
            self.config.timeout,
            self.client
                .post(format!(
                    "{}/v2/checkout/orders/{}/capture",
                    self.base_url, order_id
                ))
                .header("Authorization", format!("Bearer {}", access_token))
                .header("Content-Type", "application/json")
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
                &format!("PayPal API error ({}): {}", status, error_text),
            ));
        }

        // PayPal returns order with captures array
        let order_response: serde_json::Value = response.json().await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to parse response: {}", e),
            )
        })?;

        // Extract capture from purchase_units[0].payments.captures[0]
        let capture = order_response
            .get("purchase_units")
            .and_then(|pu| pu.as_array())
            .and_then(|pu| pu.first())
            .and_then(|pu| pu.get("payments"))
            .and_then(|p| p.get("captures"))
            .and_then(|c| c.as_array())
            .and_then(|c| c.first());

        if capture.is_none() {
            return Err(Error::new(
                ErrorCode::InternalError,
                "No capture found in response",
            ));
        }

        let payment_capture: PaymentCapture = serde_json::from_value(capture.unwrap().clone())
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to parse capture: {}", e),
                )
            })?;

        info!("Captured PayPal order: {}", order_id);
        Ok(payment_capture)
    }

    /// Refund payment
    pub async fn refund_payment(
        &self,
        capture_id: &str,
        amount: Option<f64>,
    ) -> Result<PayPalRefund> {
        let access_token = self.get_access_token().await?;

        let mut request_body = serde_json::json!({});
        if let Some(amt) = amount {
            request_body["amount"] = serde_json::json!({
                "value": format!("{:.2}", amt),
                "currency_code": "USD" // TODO: Get from capture
            });
        }

        let response = timeout(
            self.config.timeout,
            self.client
                .post(format!(
                    "{}/v2/payments/captures/{}/refund",
                    self.base_url, capture_id
                ))
                .header("Authorization", format!("Bearer {}", access_token))
                .header("Content-Type", "application/json")
                .json(&request_body)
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
                &format!("PayPal API error ({}): {}", status, error_text),
            ));
        }

        let refund: PayPalRefund = response.json().await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to parse response: {}", e),
            )
        })?;

        info!("Refunded PayPal payment: {}", refund.id);
        Ok(refund)
    }

    /// Get order
    pub async fn get_order(&self, order_id: &str) -> Result<PayPalOrder> {
        let access_token = self.get_access_token().await?;

        let response = timeout(
            self.config.timeout,
            self.client
                .get(format!("{}/v2/checkout/orders/{}", self.base_url, order_id))
                .header("Authorization", format!("Bearer {}", access_token))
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
                &format!("PayPal API error ({}): {}", status, error_text),
            ));
        }

        let order: PayPalOrder = response.json().await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to parse response: {}", e),
            )
        })?;

        Ok(order)
    }
}
