//! Security - Encryption, DDoS protection, sanitization.
//! Uses shared library components.

pub use usc_platform_shared::security::{
    decrypt, encrypt, hash_password, verify_password, DdosConfig, DdosProtection, DdosResult,
    Sanitizer, SecurityHeaders,
};
