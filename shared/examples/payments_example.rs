//! Example: Payment Gateway Clients (Stripe & PayPal)
//!
//! Chạy: cargo run --example payments_example
//!
//! Note: Requires valid API keys/credentials:
//! - Stripe: STRIPE_SECRET_KEY environment variable
//! - PayPal: PAYPAL_CLIENT_ID, PAYPAL_CLIENT_SECRET environment variables

use std::time::Duration;
use tracing::info;
use usc_platform_shared::payments::{PayPalClient, PayPalConfig, StripeClient, StripeConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    info!("💳 Payment Gateway Clients Example");

    // 1. Stripe
    info!("--- Stripe ---");
    let stripe_secret_key =
        std::env::var("STRIPE_SECRET_KEY").unwrap_or_else(|_| "sk_test_...".to_string());

    let stripe_config = StripeConfig {
        secret_key: stripe_secret_key.clone(),
        publishable_key: std::env::var("STRIPE_PUBLISHABLE_KEY").ok(),
        webhook_secret: std::env::var("STRIPE_WEBHOOK_SECRET").ok(),
        timeout: Duration::from_secs(30),
        api_version: "2024-11-20.acacia".to_string(),
    };

    let stripe = match StripeClient::new(stripe_config) {
        Ok(client) => {
            info!("✅ Stripe client created");
            client
        }
        Err(e) => {
            info!("⚠️  Stripe client creation failed: {}", e);
            info!("ℹ️  Set STRIPE_SECRET_KEY environment variable with valid key");
            return Ok(());
        }
    };

    // Create payment intent
    // Note: Requires valid Stripe API key
    match stripe.create_payment_intent(1000, "usd", None, None).await {
        Ok(payment_intent) => {
            info!("✅ Payment intent created: {}", payment_intent.id);
            info!(
                "   Amount: {} {}",
                payment_intent.amount, payment_intent.currency
            );
            info!("   Status: {:?}", payment_intent.status);
        }
        Err(e) => {
            info!("⚠️  Stripe create_payment_intent failed: {}", e);
            info!("ℹ️  This is expected if STRIPE_SECRET_KEY is not valid");
        }
    }

    // Get payment intent
    // Note: Requires valid payment intent ID
    // match stripe.get_payment_intent("pi_...").await {
    //     Ok(payment_intent) => {
    //         info!("✅ Payment intent retrieved: {}", payment_intent.id);
    //     }
    //     Err(e) => {
    //         info!("⚠️  Stripe get_payment_intent failed: {}", e);
    //     }
    // }

    // Create customer
    match stripe
        .create_customer(Some("test@example.com"), Some("Test User"))
        .await
    {
        Ok(customer) => {
            info!("✅ Customer created: {}", customer.id);
        }
        Err(e) => {
            info!("⚠️  Stripe create_customer failed: {}", e);
        }
    }

    // 2. PayPal
    info!("--- PayPal ---");
    let paypal_client_id =
        std::env::var("PAYPAL_CLIENT_ID").unwrap_or_else(|_| "test_client_id".to_string());
    let paypal_client_secret =
        std::env::var("PAYPAL_CLIENT_SECRET").unwrap_or_else(|_| "test_client_secret".to_string());
    let paypal_mode = std::env::var("PAYPAL_MODE").unwrap_or_else(|_| "sandbox".to_string());

    let paypal_config = PayPalConfig {
        client_id: paypal_client_id.clone(),
        client_secret: paypal_client_secret.clone(),
        mode: paypal_mode.clone(),
        timeout: Duration::from_secs(30),
    };

    let paypal = match PayPalClient::new(paypal_config) {
        Ok(client) => {
            info!("✅ PayPal client created (mode: {})", paypal_mode);
            client
        }
        Err(e) => {
            info!("⚠️  PayPal client creation failed: {}", e);
            info!("ℹ️  Set PAYPAL_CLIENT_ID and PAYPAL_CLIENT_SECRET environment variables");
            return Ok(());
        }
    };

    // Create order
    // Note: Requires valid PayPal credentials
    match paypal
        .create_order(
            10.0,
            "USD",
            "https://return.example.com",
            "https://cancel.example.com",
        )
        .await
    {
        Ok(order) => {
            info!("✅ PayPal order created: {}", order.id);
            info!("   Status: {:?}", order.status);
            if let Some(approve_link) = order.links.iter().find(|l| l.rel == "approve") {
                info!("   Approval URL: {}", approve_link.href);
            }
        }
        Err(e) => {
            info!("⚠️  PayPal create_order failed: {}", e);
            info!("ℹ️  This is expected if PayPal credentials are not valid");
        }
    }

    // Get order
    // Note: Requires valid order ID
    // match paypal.get_order("ORDER_ID").await {
    //     Ok(order) => {
    //         info!("✅ PayPal order retrieved: {}", order.id);
    //     }
    //     Err(e) => {
    //         info!("⚠️  PayPal get_order failed: {}", e);
    //     }
    // }

    info!("✅ Payment gateway clients example completed");

    Ok(())
}
