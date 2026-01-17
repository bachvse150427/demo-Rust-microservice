//! Authentication and authorization utilities
//!
//! Provides Opaque Token (HMAC) management, OAuth integration, RBAC, and auth middleware.
//! Opaque Token has been replaced with Opaque Token for better security and instant revocation.

pub mod middleware;
pub mod oauth;
pub mod opaque_token;
pub mod rbac;
pub mod tokens;

// Re-export commonly used types
pub use middleware::*;
pub use oauth::*;
pub use opaque_token::{OpaqueTokenError, OpaqueTokenManager, TokenClaims, TokenMetadata};
pub use rbac::*;
pub use tokens::*;
