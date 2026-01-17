//! Payment Gateway Clients
//!
//! Common payment gateway clients (Stripe, PayPal) for all services.
//!
//! ## Purpose
//!
//! Provides shared payment gateway client wrappers that can be used by:
//! - Service-05 Wallet: Fiat Gateway (USC ↔ fiat conversion)
//! - Service-14 Commerce: Commerce payments (orders)
//! - Service-20 Advertising: Advertising payments (optional fiat)
//!
//! ## Architecture
//!
//! - **Shared Library**: Payment gateway clients (Stripe, PayPal wrappers)
//! - **Service Level**: Payment business logic (fiat gateway, order payments, ad payments)
//!
//! Similar to storage pattern:
//! - Shared: MinIO client (generic)
//! - Service-11: Storage module (service-specific logic)

pub mod paypal;
pub mod stripe;

// Re-export commonly used types (wildcard)
pub use paypal::*;
pub use stripe::*;
