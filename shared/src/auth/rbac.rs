//! Role-Based Access Control (RBAC)
//!
//! Generic RBAC implementation for authorization across all services.
//!
//! ## Features
//!
//! - Role-based authorization with Role enum
//! - Permission-based authorization with Permission enum
//! - Method-level access control with RbacPolicy
//! - Flexible policy configuration
//! - Works with TokenClaims from auth module
//!
//! ## Example
//!
//! ```rust,ignore
//! use usc_platform_shared::auth::{TokenClaims, RbacPolicy, RbacManager, Role, Permission};
//!
//! // Create RBAC manager
//! let mut manager = RbacManager::new();
//!
//! // Check permission
//! let roles = vec![Role::Admin];
//! assert!(manager.check_permission(&roles, &Permission::ReadUser).is_ok());
//! ```

use super::TokenClaims;
use std::str::FromStr;
use thiserror::Error;

// ============================================================================
// Role & Permission Enums (for middleware compatibility)
// ============================================================================

/// User roles
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Role {
    /// System administrator
    Admin,
    /// Content moderator
    Moderator,
    /// Content creator
    Creator,
    /// Regular user
    User,
    /// Service account (for inter-service communication)
    Service,
    /// Guest (unauthenticated)
    Guest,
}

// Implement FromStr trait for Role
impl FromStr for Role {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "admin" => Ok(Role::Admin),
            "moderator" => Ok(Role::Moderator),
            "creator" => Ok(Role::Creator),
            "user" => Ok(Role::User),
            "service" => Ok(Role::Service),
            "guest" => Ok(Role::Guest),
            _ => Err(format!("Unknown role: {}", s)),
        }
    }
}

impl Role {
    /// Convert to string
    pub fn as_str(&self) -> &'static str {
        match self {
            Role::Admin => "admin",
            Role::Moderator => "moderator",
            Role::Creator => "creator",
            Role::User => "user",
            Role::Service => "service",
            Role::Guest => "guest",
        }
    }
}

/// Permissions for RBAC
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Permission {
    // User permissions
    ReadUser,
    WriteUser,
    DeleteUser,
    // Content permissions
    ReadContent,
    WriteContent,
    DeleteContent,
    ModerateContent,
    // Admin permissions
    ManageUsers,
    ManageRoles,
    ManageSystem,
    ViewAnalytics,
    // Service permissions
    ServiceCall,
}

impl Permission {
    /// Get required roles for this permission
    pub fn required_roles(&self) -> &[Role] {
        match self {
            // User permissions - all authenticated users
            Permission::ReadUser => &[Role::User, Role::Creator, Role::Moderator, Role::Admin],
            Permission::WriteUser => &[Role::User, Role::Creator, Role::Moderator, Role::Admin],
            Permission::DeleteUser => &[Role::Admin],
            // Content permissions
            Permission::ReadContent => &[Role::User, Role::Creator, Role::Moderator, Role::Admin],
            Permission::WriteContent => &[Role::Creator, Role::Moderator, Role::Admin],
            Permission::DeleteContent => &[Role::Moderator, Role::Admin],
            Permission::ModerateContent => &[Role::Moderator, Role::Admin],
            // Admin permissions
            Permission::ManageUsers => &[Role::Admin],
            Permission::ManageRoles => &[Role::Admin],
            Permission::ManageSystem => &[Role::Admin],
            Permission::ViewAnalytics => &[Role::Moderator, Role::Admin],
            // Service permissions
            Permission::ServiceCall => &[Role::Service, Role::Admin],
        }
    }
}

/// RBAC error
#[derive(Debug, Error)]
pub enum RbacError {
    #[error("Permission denied: {0}")]
    PermissionDenied(String),
    #[error("Invalid role: {0}")]
    InvalidRole(String),
}

/// RBAC Policy - defines access control rules for a specific method/endpoint
#[derive(Debug, Clone)]
pub struct RbacPolicy {
    /// Method path (e.g., "/gateway.v1.GatewayProxy/ProxyRequest")
    pub method: String,
    /// Required roles (any of these roles grants access)
    pub required_roles: Vec<String>,
    /// Required permissions (any of these permissions grants access)
    pub required_permissions: Vec<String>,
    /// Whether to allow access if no requirements are specified
    pub allow_if_no_requirements: bool,
}

impl RbacPolicy {
    /// Create new RBAC policy for a method
    pub fn new(method: impl Into<String>) -> Self {
        Self {
            method: method.into(),
            required_roles: Vec::new(),
            required_permissions: Vec::new(),
            allow_if_no_requirements: true,
        }
    }

    /// Add required role (any match grants access)
    pub fn require_role(mut self, role: impl Into<String>) -> Self {
        self.required_roles.push(role.into());
        self
    }

    /// Add multiple required roles
    pub fn require_roles(mut self, roles: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.required_roles
            .extend(roles.into_iter().map(Into::into));
        self
    }

    /// Add required permission (any match grants access)
    pub fn require_permission(mut self, permission: impl Into<String>) -> Self {
        self.required_permissions.push(permission.into());
        self
    }

    /// Add multiple required permissions
    pub fn require_permissions(
        mut self,
        permissions: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.required_permissions
            .extend(permissions.into_iter().map(Into::into));
        self
    }

    /// Set whether to deny access if no requirements are specified
    pub fn deny_if_no_requirements(mut self) -> Self {
        self.allow_if_no_requirements = false;
        self
    }

    /// Check if claims satisfy this policy
    pub fn check(&self, claims: &TokenClaims) -> bool {
        // If no requirements, use configured default
        if self.required_roles.is_empty() && self.required_permissions.is_empty() {
            return self.allow_if_no_requirements;
        }

        // Check roles (any match grants access)
        for required_role in &self.required_roles {
            if claims.roles.contains(required_role) {
                return true;
            }
        }

        // Check permissions (any match grants access)
        for required_permission in &self.required_permissions {
            if claims.permissions.contains(required_permission) {
                return true;
            }
        }

        // No match found
        false
    }
}

/// RBAC Manager - manages access control policies
#[derive(Debug, Clone, Default)]
pub struct RbacManager {
    policies: Vec<RbacPolicy>,
    /// Default behavior when no policy matches (true = allow, false = deny)
    default_allow: bool,
}

impl RbacManager {
    /// Create new RBAC manager with default-allow behavior
    pub fn new() -> Self {
        Self {
            policies: Vec::new(),
            default_allow: true,
        }
    }

    /// Create new RBAC manager with default-deny behavior (more secure)
    pub fn new_strict() -> Self {
        Self {
            policies: Vec::new(),
            default_allow: false,
        }
    }

    /// Add policy
    pub fn add_policy(&mut self, policy: RbacPolicy) {
        self.policies.push(policy);
    }

    /// Add multiple policies
    pub fn add_policies(&mut self, policies: impl IntoIterator<Item = RbacPolicy>) {
        self.policies.extend(policies);
    }

    /// Set default behavior when no policy matches
    pub fn set_default_allow(&mut self, allow: bool) {
        self.default_allow = allow;
    }

    /// Check if claims have access to method
    pub fn check_access(&self, method: &str, claims: &TokenClaims) -> bool {
        // Find policy for this method
        if let Some(policy) = self.policies.iter().find(|p| p.method == method) {
            policy.check(claims)
        } else {
            // No policy defined - use default behavior
            self.default_allow
        }
    }

    /// Check if claims have access to method with prefix matching
    ///
    /// Useful for hierarchical paths like "/api/admin/*"
    pub fn check_access_prefix(&self, method: &str, claims: &TokenClaims) -> bool {
        // First try exact match
        if let Some(policy) = self.policies.iter().find(|p| p.method == method) {
            return policy.check(claims);
        }

        // Try prefix match (longest prefix first)
        let mut matching_policies: Vec<_> = self
            .policies
            .iter()
            .filter(|p| method.starts_with(&p.method))
            .collect();

        matching_policies.sort_by(|a, b| b.method.len().cmp(&a.method.len()));

        if let Some(policy) = matching_policies.first() {
            policy.check(claims)
        } else {
            self.default_allow
        }
    }

    /// Get all policies
    pub fn policies(&self) -> &[RbacPolicy] {
        &self.policies
    }

    /// Check if user has specific role
    pub fn has_role(claims: &TokenClaims, role: &str) -> bool {
        claims.roles.contains(&role.to_string())
    }

    /// Check if user has any of the specified roles
    pub fn has_any_role(claims: &TokenClaims, roles: &[&str]) -> bool {
        roles
            .iter()
            .any(|role| claims.roles.contains(&role.to_string()))
    }

    /// Check if user has all of the specified roles
    pub fn has_all_roles(claims: &TokenClaims, roles: &[&str]) -> bool {
        roles
            .iter()
            .all(|role| claims.roles.contains(&role.to_string()))
    }

    /// Check if user has specific permission
    pub fn has_permission(claims: &TokenClaims, permission: &str) -> bool {
        claims.permissions.contains(&permission.to_string())
    }

    /// Check if user has any of the specified permissions
    pub fn has_any_permission(claims: &TokenClaims, permissions: &[&str]) -> bool {
        permissions
            .iter()
            .any(|perm| claims.permissions.contains(&perm.to_string()))
    }

    /// Check if user has all of the specified permissions
    pub fn has_all_permissions(claims: &TokenClaims, permissions: &[&str]) -> bool {
        permissions
            .iter()
            .all(|perm| claims.permissions.contains(&perm.to_string()))
    }

    /// Check if user is admin
    pub fn is_admin(claims: &TokenClaims) -> bool {
        Self::has_role(claims, "admin")
    }

    /// Check if user is regular user
    pub fn is_user(claims: &TokenClaims) -> bool {
        Self::has_role(claims, "user")
    }

    /// Check if user is service account
    pub fn is_service(claims: &TokenClaims) -> bool {
        Self::has_role(claims, "service")
    }

    /// Check permission for given roles (for middleware compatibility)
    pub fn check_permission(
        &self,
        roles: &[Role],
        permission: &Permission,
    ) -> Result<(), RbacError> {
        let required_roles = permission.required_roles();

        for role in roles {
            if required_roles.contains(role) {
                return Ok(());
            }
        }

        Err(RbacError::PermissionDenied(format!(
            "None of the user roles {:?} have permission {:?}",
            roles, permission
        )))
    }

    /// Check permission using TokenClaims
    pub fn check_permission_claims(
        &self,
        claims: &TokenClaims,
        permission: &Permission,
    ) -> Result<(), RbacError> {
        let roles: Vec<Role> = claims.roles.iter().filter_map(|r| r.parse().ok()).collect();

        self.check_permission(&roles, permission)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_test_claims(roles: Vec<&str>, permissions: Vec<&str>) -> TokenClaims {
        TokenClaims {
            sub: "test_user".to_string(),
            exp: 9999999999,
            iat: 1234567890,
            roles: roles.into_iter().map(|s| s.to_string()).collect(),
            permissions: permissions.into_iter().map(|s| s.to_string()).collect(),
        }
    }

    #[test]
    fn test_rbac_policy_check_with_role() {
        let policy = RbacPolicy::new("/test/method").require_role("admin");

        let admin_claims = create_test_claims(vec!["admin"], vec![]);
        let user_claims = create_test_claims(vec!["user"], vec![]);

        assert!(policy.check(&admin_claims));
        assert!(!policy.check(&user_claims));
    }

    #[test]
    fn test_rbac_policy_check_with_permission() {
        let policy = RbacPolicy::new("/test/method").require_permission("read:data");

        let with_permission = create_test_claims(vec![], vec!["read:data"]);
        let without_permission = create_test_claims(vec![], vec!["write:data"]);

        assert!(policy.check(&with_permission));
        assert!(!policy.check(&without_permission));
    }

    #[test]
    fn test_rbac_policy_check_any_match() {
        let policy = RbacPolicy::new("/test/method")
            .require_role("admin")
            .require_role("user");

        let admin_claims = create_test_claims(vec!["admin"], vec![]);
        let user_claims = create_test_claims(vec!["user"], vec![]);
        let guest_claims = create_test_claims(vec!["guest"], vec![]);

        assert!(policy.check(&admin_claims));
        assert!(policy.check(&user_claims));
        assert!(!policy.check(&guest_claims));
    }

    #[test]
    fn test_rbac_policy_multiple_roles() {
        let policy =
            RbacPolicy::new("/test/method").require_roles(vec!["admin", "moderator", "user"]);

        let admin_claims = create_test_claims(vec!["admin"], vec![]);
        let moderator_claims = create_test_claims(vec!["moderator"], vec![]);
        let guest_claims = create_test_claims(vec!["guest"], vec![]);

        assert!(policy.check(&admin_claims));
        assert!(policy.check(&moderator_claims));
        assert!(!policy.check(&guest_claims));
    }

    #[test]
    fn test_rbac_manager_check_access() {
        let mut manager = RbacManager::new();
        manager.add_policy(
            RbacPolicy::new("/api/admin")
                .require_role("admin")
                .require_role("user"),
        );

        let user_claims = create_test_claims(vec!["user"], vec![]);
        let admin_claims = create_test_claims(vec!["admin"], vec![]);
        let guest_claims = create_test_claims(vec!["guest"], vec![]);

        // User and admin should have access
        assert!(manager.check_access("/api/admin", &user_claims));
        assert!(manager.check_access("/api/admin", &admin_claims));

        // Guest should not have access
        assert!(!manager.check_access("/api/admin", &guest_claims));
    }

    #[test]
    fn test_rbac_manager_default_allow() {
        let manager = RbacManager::new();
        let claims = create_test_claims(vec!["user"], vec![]);

        // No policy defined, default is allow
        assert!(manager.check_access("/unknown/method", &claims));
    }

    #[test]
    fn test_rbac_manager_default_deny() {
        let manager = RbacManager::new_strict();
        let claims = create_test_claims(vec!["user"], vec![]);

        // No policy defined, strict mode denies
        assert!(!manager.check_access("/unknown/method", &claims));
    }

    #[test]
    fn test_rbac_manager_prefix_matching() {
        let mut manager = RbacManager::new();
        manager.add_policy(RbacPolicy::new("/api/admin").require_role("admin"));

        let admin_claims = create_test_claims(vec!["admin"], vec![]);
        let user_claims = create_test_claims(vec!["user"], vec![]);

        // Prefix match
        assert!(manager.check_access_prefix("/api/admin/users", &admin_claims));
        assert!(!manager.check_access_prefix("/api/admin/users", &user_claims));
    }

    #[test]
    fn test_rbac_manager_helper_functions() {
        let admin_claims = create_test_claims(vec!["admin"], vec!["read:all"]);
        let user_claims = create_test_claims(vec!["user"], vec!["read:own"]);

        assert!(RbacManager::is_admin(&admin_claims));
        assert!(!RbacManager::is_admin(&user_claims));

        assert!(RbacManager::is_user(&user_claims));
        assert!(!RbacManager::is_user(&admin_claims));

        assert!(RbacManager::has_permission(&admin_claims, "read:all"));
        assert!(!RbacManager::has_permission(&user_claims, "read:all"));
    }

    #[test]
    fn test_rbac_manager_has_any_role() {
        let claims = create_test_claims(vec!["user", "moderator"], vec![]);

        assert!(RbacManager::has_any_role(&claims, &["admin", "user"]));
        assert!(RbacManager::has_any_role(&claims, &["moderator"]));
        assert!(!RbacManager::has_any_role(&claims, &["admin", "superuser"]));
    }

    #[test]
    fn test_rbac_manager_has_all_roles() {
        let claims = create_test_claims(vec!["user", "moderator"], vec![]);

        assert!(RbacManager::has_all_roles(&claims, &["user", "moderator"]));
        assert!(!RbacManager::has_all_roles(&claims, &["user", "admin"]));
    }

    #[test]
    fn test_rbac_policy_deny_if_no_requirements() {
        let policy = RbacPolicy::new("/test/method").deny_if_no_requirements();

        let claims = create_test_claims(vec!["user"], vec![]);

        // No requirements but deny_if_no_requirements is set
        assert!(!policy.check(&claims));
    }
}
