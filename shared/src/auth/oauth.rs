//! OAuth integration utilities
//!
//! OAuth 2.0 provider integration (Google, Facebook, Apple).
//!
//! Note: String allocations in OAuth client configuration are one-time costs
//! and acceptable. The main allocations occur during client setup, not in hot paths.

use oauth2::{basic::BasicClient, AuthUrl, ClientId, ClientSecret, RedirectUrl, TokenUrl};
use serde::{Deserialize, Serialize};
use thiserror::Error;

// OAuth provider URLs (static to avoid repeated allocations)
const GOOGLE_AUTH_URL: &str = "https://accounts.google.com/o/oauth2/v2/auth";
const GOOGLE_TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
const FACEBOOK_AUTH_URL: &str = "https://www.facebook.com/v18.0/dialog/oauth";
const FACEBOOK_TOKEN_URL: &str = "https://graph.facebook.com/v18.0/oauth/access_token";
const APPLE_AUTH_URL: &str = "https://appleid.apple.com/auth/authorize";
const APPLE_TOKEN_URL: &str = "https://appleid.apple.com/auth/token";

/// OAuth provider types
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OAuthProvider {
    Google,
    Facebook,
    Apple,
}

/// OAuth token response
#[derive(Debug, Serialize, Deserialize)]
pub struct OAuthToken {
    pub access_token: String,
    pub token_type: String,
    pub expires_in: Option<u64>,
    pub refresh_token: Option<String>,
}

/// OAuth user info
#[derive(Debug, Serialize, Deserialize)]
pub struct OAuthUserInfo {
    pub id: String,
    pub email: Option<String>,
    pub name: Option<String>,
    pub picture: Option<String>,
}

/// OAuth errors
#[derive(Debug, Error)]
pub enum OAuthError {
    #[error("Invalid provider")]
    InvalidProvider,
    #[error("OAuth error: {0}")]
    OAuthError(String),
    #[error("Network error: {0}")]
    NetworkError(String),
}

/// OAuth client manager
pub struct OAuthClient {
    google: Option<BasicClient>,
    facebook: Option<BasicClient>,
    apple: Option<BasicClient>,
}

impl OAuthClient {
    /// Create new OAuth client
    pub fn new() -> Self {
        OAuthClient {
            google: None,
            facebook: None,
            apple: None,
        }
    }

    /// Configure Google OAuth
    /// Note: String allocations here are one-time costs during client setup
    pub fn with_google(
        mut self,
        client_id: &str,
        client_secret: &str,
        redirect_url: &str,
    ) -> Result<Self, OAuthError> {
        let client = BasicClient::new(
            ClientId::new(client_id.to_string()),
            Some(ClientSecret::new(client_secret.to_string())),
            AuthUrl::new(GOOGLE_AUTH_URL.to_string())
                .map_err(|e| OAuthError::OAuthError(e.to_string()))?,
            Some(
                TokenUrl::new(GOOGLE_TOKEN_URL.to_string())
                    .map_err(|e| OAuthError::OAuthError(e.to_string()))?,
            ),
        )
        .set_redirect_uri(
            RedirectUrl::new(redirect_url.to_string())
                .map_err(|e| OAuthError::OAuthError(e.to_string()))?,
        );
        self.google = Some(client);
        Ok(self)
    }

    /// Configure Facebook OAuth
    /// Note: String allocations here are one-time costs during client setup
    pub fn with_facebook(
        mut self,
        client_id: &str,
        client_secret: &str,
        redirect_url: &str,
    ) -> Result<Self, OAuthError> {
        let client = BasicClient::new(
            ClientId::new(client_id.to_string()),
            Some(ClientSecret::new(client_secret.to_string())),
            AuthUrl::new(FACEBOOK_AUTH_URL.to_string())
                .map_err(|e| OAuthError::OAuthError(e.to_string()))?,
            Some(
                TokenUrl::new(FACEBOOK_TOKEN_URL.to_string())
                    .map_err(|e| OAuthError::OAuthError(e.to_string()))?,
            ),
        )
        .set_redirect_uri(
            RedirectUrl::new(redirect_url.to_string())
                .map_err(|e| OAuthError::OAuthError(e.to_string()))?,
        );
        self.facebook = Some(client);
        Ok(self)
    }

    /// Configure Apple OAuth
    /// Note: String allocations here are one-time costs during client setup
    pub fn with_apple(
        mut self,
        client_id: &str,
        client_secret: &str,
        redirect_url: &str,
    ) -> Result<Self, OAuthError> {
        let client = BasicClient::new(
            ClientId::new(client_id.to_string()),
            Some(ClientSecret::new(client_secret.to_string())),
            AuthUrl::new(APPLE_AUTH_URL.to_string())
                .map_err(|e| OAuthError::OAuthError(e.to_string()))?,
            Some(
                TokenUrl::new(APPLE_TOKEN_URL.to_string())
                    .map_err(|e| OAuthError::OAuthError(e.to_string()))?,
            ),
        )
        .set_redirect_uri(
            RedirectUrl::new(redirect_url.to_string())
                .map_err(|e| OAuthError::OAuthError(e.to_string()))?,
        );
        self.apple = Some(client);
        Ok(self)
    }

    /// Get authorization URL for provider
    pub fn get_authorization_url(&self, provider: OAuthProvider) -> Result<String, OAuthError> {
        match provider {
            OAuthProvider::Google => {
                if let Some(client) = &self.google {
                    let (url, _) = client.authorize_url(oauth2::CsrfToken::new_random).url();
                    Ok(url.to_string())
                } else {
                    Err(OAuthError::InvalidProvider)
                }
            }
            OAuthProvider::Facebook => {
                if let Some(client) = &self.facebook {
                    let (url, _) = client.authorize_url(oauth2::CsrfToken::new_random).url();
                    Ok(url.to_string())
                } else {
                    Err(OAuthError::InvalidProvider)
                }
            }
            OAuthProvider::Apple => {
                if let Some(client) = &self.apple {
                    let (url, _) = client.authorize_url(oauth2::CsrfToken::new_random).url();
                    Ok(url.to_string())
                } else {
                    Err(OAuthError::InvalidProvider)
                }
            }
        }
    }
}

impl Default for OAuthClient {
    fn default() -> Self {
        Self::new()
    }
}
