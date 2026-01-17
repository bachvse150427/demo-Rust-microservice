//! Authentication - Opaque token validation, RBAC authorization.
//! Uses shared library components.

pub use usc_platform_shared::auth::{
    // Middleware
    AuthContext,
    AuthMiddleware,
    AuthMiddlewareError,
    // OAuth
    OAuthClient,
    OAuthError,
    OAuthProvider,
    OAuthToken,
    OAuthUserInfo,
    // Opaque token
    OpaqueTokenError,
    OpaqueTokenManager,
    // RBAC
    Permission,
    RbacError,
    RbacManager,
    RbacPolicy,
    Role,
    TokenClaims,
    // Token manager
    TokenManager,
    TokenManagerError,
    TokenMetadata,
};
