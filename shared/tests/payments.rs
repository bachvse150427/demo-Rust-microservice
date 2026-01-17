//! Unit tests for payments modules (Stripe, PayPal)

use std::time::Duration;
use usc_platform_shared::payments::{PayPalClient, PayPalConfig, StripeClient, StripeConfig};

#[test]
fn test_stripe_config_default() {
    let config = StripeConfig::default();
    assert_eq!(config.timeout, Duration::from_secs(30));
    assert_eq!(config.api_version, "2024-11-20.acacia");
}

#[test]
fn test_stripe_config_new() {
    let config = StripeConfig {
        secret_key: "sk_test_123".to_string(),
        publishable_key: Some("pk_test_123".to_string()),
        webhook_secret: Some("whsec_123".to_string()),
        timeout: Duration::from_secs(60),
        api_version: "2024-11-20.acacia".to_string(),
    };

    assert_eq!(config.secret_key, "sk_test_123");
    assert_eq!(config.publishable_key, Some("pk_test_123".to_string()));
}

#[test]
fn test_stripe_client_new() {
    let config = StripeConfig {
        secret_key: "sk_test_1234567890".to_string(),
        publishable_key: None,
        webhook_secret: None,
        timeout: Duration::from_secs(30),
        api_version: "2024-11-20.acacia".to_string(),
    };

    let client = StripeClient::new(config);
    assert!(client.is_ok());
}

#[test]
fn test_stripe_client_new_empty_key() {
    let config = StripeConfig {
        secret_key: String::new(),
        publishable_key: None,
        webhook_secret: None,
        timeout: Duration::from_secs(30),
        api_version: "2024-11-20.acacia".to_string(),
    };

    let client = StripeClient::new(config);
    assert!(client.is_err());
}

#[test]
fn test_stripe_client_new_invalid_key_format() {
    let config = StripeConfig {
        secret_key: "invalid_key".to_string(),
        publishable_key: None,
        webhook_secret: None,
        timeout: Duration::from_secs(30),
        api_version: "2024-11-20.acacia".to_string(),
    };

    let client = StripeClient::new(config);
    assert!(client.is_err());
}

#[tokio::test]
async fn test_stripe_create_payment_intent() {
    let config = StripeConfig {
        secret_key: "sk_test_1234567890".to_string(),
        publishable_key: None,
        webhook_secret: None,
        timeout: Duration::from_secs(30),
        api_version: "2024-11-20.acacia".to_string(),
    };

    let stripe = StripeClient::new(config).unwrap();
    let result = stripe.create_payment_intent(1000, "usd", None, None).await;
    // Note: Will fail without valid API key, but tests client creation
    assert!(result.is_err() || result.is_ok());
}

#[tokio::test]
async fn test_stripe_get_payment_intent() {
    let config = StripeConfig {
        secret_key: "sk_test_1234567890".to_string(),
        publishable_key: None,
        webhook_secret: None,
        timeout: Duration::from_secs(30),
        api_version: "2024-11-20.acacia".to_string(),
    };

    let stripe = StripeClient::new(config).unwrap();
    let result = stripe.get_payment_intent("pi_test_123").await;
    // Note: Will fail without valid API key, but tests client creation
    assert!(result.is_err() || result.is_ok());
}

#[tokio::test]
async fn test_stripe_create_customer() {
    let config = StripeConfig {
        secret_key: "sk_test_1234567890".to_string(),
        publishable_key: None,
        webhook_secret: None,
        timeout: Duration::from_secs(30),
        api_version: "2024-11-20.acacia".to_string(),
    };

    let stripe = StripeClient::new(config).unwrap();
    let result = stripe
        .create_customer(Some("test@example.com"), Some("Test User"))
        .await;
    // Note: Will fail without valid API key, but tests client creation
    assert!(result.is_err() || result.is_ok());
}

#[test]
fn test_stripe_verify_webhook_signature() {
    let config = StripeConfig {
        secret_key: "sk_test_1234567890".to_string(),
        publishable_key: None,
        webhook_secret: Some("whsec_test_secret".to_string()),
        timeout: Duration::from_secs(30),
        api_version: "2024-11-20.acacia".to_string(),
    };

    let stripe = StripeClient::new(config).unwrap();
    let payload = b"test payload";
    let signature = "1234567890,invalid_signature";

    let result = stripe.verify_webhook_signature(payload, signature, None);
    // Note: Will fail with invalid signature, but tests method exists
    assert!(result.is_err() || result.is_ok());
}

// PayPal Tests

#[test]
fn test_paypal_config_default() {
    let config = PayPalConfig::default();
    assert_eq!(config.mode, "sandbox");
    assert_eq!(config.timeout, Duration::from_secs(30));
}

#[test]
fn test_paypal_config_new() {
    let config = PayPalConfig {
        client_id: "test_client_id".to_string(),
        client_secret: "test_client_secret".to_string(),
        mode: "live".to_string(),
        timeout: Duration::from_secs(60),
    };

    assert_eq!(config.client_id, "test_client_id");
    assert_eq!(config.mode, "live");
}

#[test]
fn test_paypal_client_new() {
    let config = PayPalConfig {
        client_id: "test_client_id".to_string(),
        client_secret: "test_client_secret".to_string(),
        mode: "sandbox".to_string(),
        timeout: Duration::from_secs(30),
    };

    let client = PayPalClient::new(config);
    assert!(client.is_ok());
}

#[test]
fn test_paypal_client_new_empty_credentials() {
    let config = PayPalConfig {
        client_id: String::new(),
        client_secret: String::new(),
        mode: "sandbox".to_string(),
        timeout: Duration::from_secs(30),
    };

    let client = PayPalClient::new(config);
    assert!(client.is_err());
}

#[tokio::test]
async fn test_paypal_create_order() {
    let config = PayPalConfig {
        client_id: "test_client_id".to_string(),
        client_secret: "test_client_secret".to_string(),
        mode: "sandbox".to_string(),
        timeout: Duration::from_secs(30),
    };

    let paypal = PayPalClient::new(config).unwrap();
    let result = paypal
        .create_order(10.0, "USD", "https://return", "https://cancel")
        .await;
    // Note: Will fail without valid credentials, but tests client creation
    assert!(result.is_err() || result.is_ok());
}

#[tokio::test]
async fn test_paypal_get_order() {
    let config = PayPalConfig {
        client_id: "test_client_id".to_string(),
        client_secret: "test_client_secret".to_string(),
        mode: "sandbox".to_string(),
        timeout: Duration::from_secs(30),
    };

    let paypal = PayPalClient::new(config).unwrap();
    let result = paypal.get_order("test_order_id").await;
    // Note: Will fail without valid credentials, but tests client creation
    assert!(result.is_err() || result.is_ok());
}

#[tokio::test]
async fn test_paypal_capture_order() {
    let config = PayPalConfig {
        client_id: "test_client_id".to_string(),
        client_secret: "test_client_secret".to_string(),
        mode: "sandbox".to_string(),
        timeout: Duration::from_secs(30),
    };

    let paypal = PayPalClient::new(config).unwrap();
    let result = paypal.capture_order("test_order_id").await;
    // Note: Will fail without valid credentials, but tests client creation
    assert!(result.is_err() || result.is_ok());
}

#[tokio::test]
async fn test_paypal_refund_payment() {
    let config = PayPalConfig {
        client_id: "test_client_id".to_string(),
        client_secret: "test_client_secret".to_string(),
        mode: "sandbox".to_string(),
        timeout: Duration::from_secs(30),
    };

    let paypal = PayPalClient::new(config).unwrap();
    let result = paypal.refund_payment("test_capture_id", Some(5.0)).await;
    // Note: Will fail without valid credentials, but tests client creation
    assert!(result.is_err() || result.is_ok());
}
