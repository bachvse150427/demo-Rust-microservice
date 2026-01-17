//! Authentication middleware
//!
//! Middleware for token extraction, validation, and user context injection.

use crate::auth::opaque_token::{OpaqueTokenError, OpaqueTokenManager, TokenClaims};
use crate::auth::rbac::{Permission, RbacManager, Role};
use std::sync::Arc;
use thiserror::Error;

/// Auth context
#[derive(Debug, Clone)]
pub struct AuthContext {
    pub user_id: String,
    pub roles: Vec<Role>,
    pub claims: TokenClaims,
}

/// Auth middleware errors
#[derive(Debug, Error)]
pub enum AuthMiddlewareError {
    #[error("Missing authorization header")]
    MissingHeader,
    #[error("Invalid authorization format")]
    InvalidFormat,
    #[error("Token error: {0}")]
    TokenError(#[from] OpaqueTokenError),
    #[error("Permission denied")]
    PermissionDenied,
}

/// Auth middleware
pub struct AuthMiddleware {
    token_manager: Arc<OpaqueTokenManager>,
    rbac_manager: Arc<RbacManager>,
}

impl AuthMiddleware {
    /// Create new auth middleware
    ///
    /// Receives an `OpaqueTokenManager` instance (shared across services).
    pub fn new(token_manager: Arc<OpaqueTokenManager>) -> Self {
        AuthMiddleware {
            token_manager,
            rbac_manager: Arc::new(RbacManager::new()),
        }
    }

    /// Extract token from header (synchronous)
    pub fn extract_token(&self, auth_header: Option<&str>) -> Result<String, AuthMiddlewareError> {
        let header = auth_header.ok_or(AuthMiddlewareError::MissingHeader)?;
        if !header.starts_with("Bearer ") {
            return Err(AuthMiddlewareError::InvalidFormat);
        }
        Ok(header[7..].to_string())
    }

    /// Validate token and create auth context (async because validation may hit Redis)
    pub async fn validate_token(&self, token: &str) -> Result<AuthContext, AuthMiddlewareError> {
        let claims = self.token_manager.validate_token(token).await?;
        let roles: Vec<Role> = claims
            .roles
            .iter()
            .filter_map(|r| match r.as_str() {
                "admin" => Some(Role::Admin),
                "moderator" => Some(Role::Moderator),
                "creator" => Some(Role::Creator),
                "user" => Some(Role::User),
                _ => None,
            })
            .collect();
        Ok(AuthContext {
            user_id: claims.sub.clone(),
            roles,
            claims: claims.clone(),
        })
    }

    /// Check permission for auth context
    pub fn check_permission(
        &self,
        ctx: &AuthContext,
        permission: &Permission,
    ) -> Result<(), AuthMiddlewareError> {
        self.rbac_manager
            .check_permission(&ctx.roles, permission)
            .map_err(|_| AuthMiddlewareError::PermissionDenied)
    }
}
