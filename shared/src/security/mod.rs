//! Security utilities
//!
//! Password hashing, encryption, security headers, input sanitization, CORS, and DDoS protection.
//! Note: Opaque token utilities are in `auth::opaque_token` module.

mod cors;
pub mod ddos_protection;
mod encryption;
mod headers;
mod password;
mod sanitize;

// Re-export all symbols from submodules for convenience
pub use cors::*;
pub use ddos_protection::{DdosConfig, DdosProtection, DdosResult, IpStats};
pub use encryption::*;
pub use headers::*;
pub use password::*;
pub use sanitize::*;
