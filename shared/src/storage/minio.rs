//! MinIO object storage support
//!
//! Put/Get/Delete objects, bucket operations, và health checks.
//!
//! Uses S3-compatible REST API (MinIO is S3-compatible).

use crate::errors::{Error, ErrorCode, Result};
use chrono::Utc;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::time::Duration;
use tokio::time::timeout;
use tracing::{debug, info, warn};
use url::Url;

/// MinIO client configuration
#[derive(Debug, Clone)]
pub struct MinIOConfig {
    pub endpoint: String,
    pub access_key: String,
    pub secret_key: String,
    pub region: Option<String>,
    pub use_ssl: bool,
    pub timeout: Duration,
}

impl Default for MinIOConfig {
    fn default() -> Self {
        Self {
            endpoint: "localhost:9000".to_string(),
            access_key: String::new(),
            secret_key: String::new(),
            region: Some("us-east-1".to_string()),
            use_ssl: false,
            timeout: Duration::from_secs(30),
        }
    }
}

/// MinIO client
pub struct MinIOClient {
    config: MinIOConfig,
    client: reqwest::Client,
    base_url: String,
}

type HmacSha256 = Hmac<Sha256>;

impl MinIOClient {
    /// Create new MinIO client
    pub fn new(config: MinIOConfig) -> Result<Self> {
        if config.endpoint.is_empty() {
            return Err(Error::new(ErrorCode::InvalidInput, "Endpoint is required"));
        }

        if config.access_key.is_empty() || config.secret_key.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Access key and secret key are required",
            ));
        }

        let client = reqwest::Client::builder()
            .timeout(config.timeout)
            .danger_accept_invalid_certs(!config.use_ssl) // Allow self-signed certs for MinIO
            .build()
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to create HTTP client: {}", e),
                )
            })?;

        let protocol = if config.use_ssl { "https" } else { "http" };
        let base_url = format!("{}://{}", protocol, config.endpoint);

        Ok(Self {
            config,
            client,
            base_url,
        })
    }

    /// Generate S3 signature v4
    fn sign_request(
        &self,
        method: &str,
        path: &str,
        query: &str,
        headers: &[(&str, &str)],
        payload_hash: &str,
    ) -> String {
        let now = Utc::now();
        let date = now.format("%Y%m%d").to_string();
        let datetime = now.format("%Y%m%dT%H%M%S%Z").to_string();
        let region = self.config.region.as_deref().unwrap_or("us-east-1");

        // Create canonical request
        // Pre-allocate with estimated capacity
        let canonical_headers = headers
            .iter()
            .map(|(k, v)| {
                let mut header = String::with_capacity(k.len() + v.len() + 2);
                header.push_str(&k.to_lowercase());
                header.push(':');
                header.push_str(v.trim());
                header
            })
            .collect::<Vec<_>>()
            .join("\n");
        let signed_headers = headers
            .iter()
            .map(|(k, _)| k.to_lowercase())
            .collect::<Vec<_>>()
            .join(";");

        let canonical_request = format!(
            "{}\n{}\n{}\n{}\n\n{}\n{}",
            method, path, query, canonical_headers, signed_headers, payload_hash
        );

        // Create string to sign
        let credential_scope = format!("{}/{}/s3/aws4_request", date, region);
        let canonical_request_hash = {
            let mut hasher = Sha256::new();
            hasher.update(canonical_request.as_bytes());
            hex::encode(hasher.finalize())
        };

        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{}\n{}\n{}",
            datetime, credential_scope, canonical_request_hash
        );

        // Calculate signature
        // Pre-allocate buffer for "AWS4" + secret_key to avoid format! allocation
        let aws4_secret = {
            let mut buf = Vec::with_capacity(4 + self.config.secret_key.len());
            buf.extend_from_slice(b"AWS4");
            buf.extend_from_slice(self.config.secret_key.as_bytes());
            buf
        };
        let k_date = {
            let mut mac =
                HmacSha256::new_from_slice(&aws4_secret).expect("HMAC can take key of any size");
            mac.update(date.as_bytes());
            mac.finalize().into_bytes()
        };

        let k_region = {
            let mut mac =
                HmacSha256::new_from_slice(&k_date).expect("HMAC can take key of any size");
            mac.update(region.as_bytes());
            mac.finalize().into_bytes()
        };

        let k_service = {
            let mut mac =
                HmacSha256::new_from_slice(&k_region).expect("HMAC can take key of any size");
            mac.update(b"s3");
            mac.finalize().into_bytes()
        };

        let k_signing = {
            let mut mac =
                HmacSha256::new_from_slice(&k_service).expect("HMAC can take key of any size");
            mac.update(b"aws4_request");
            mac.finalize().into_bytes()
        };

        let signature = {
            let mut mac =
                HmacSha256::new_from_slice(&k_signing).expect("HMAC can take key of any size");
            mac.update(string_to_sign.as_bytes());
            hex::encode(mac.finalize().into_bytes())
        };

        format!(
            "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
            self.config.access_key, credential_scope, signed_headers, signature
        )
    }

    /// Get formatted datetime string
    ///
    /// Note: In production, consider caching datetime for same second to avoid repeated formatting
    fn get_datetime_string(&self) -> String {
        Utc::now().format("%Y%m%dT%H%M%SZ").to_string()
    }

    /// Build request URL
    fn build_url(&self, bucket: Option<&str>, object: Option<&str>) -> String {
        match (bucket, object) {
            (Some(b), Some(o)) => {
                // Pre-allocate with estimated capacity
                let mut url = String::with_capacity(self.base_url.len() + b.len() + o.len() + 2);
                url.push_str(&self.base_url);
                url.push('/');
                url.push_str(b);
                url.push('/');
                url.push_str(o);
                url
            }
            (Some(b), None) => {
                let mut url = String::with_capacity(self.base_url.len() + b.len() + 1);
                url.push_str(&self.base_url);
                url.push('/');
                url.push_str(b);
                url
            }
            _ => self.base_url.clone(),
        }
    }

    /// Create authorization header for S3 request
    fn create_auth_header(&self, method: &str, url: &str, payload_hash: &str) -> Result<String> {
        let parsed_url = Url::parse(url)
            .map_err(|e| Error::new(ErrorCode::InternalError, &format!("Invalid URL: {}", e)))?;

        let path = parsed_url.path();
        let query = parsed_url.query().unwrap_or("");

        let now = Utc::now();
        let datetime = now.format("%Y%m%dT%H%M%SZ").to_string();

        // Build host header with port if present
        let host_str = if let Some(port) = parsed_url.port() {
            format!("{}:{}", parsed_url.host_str().unwrap_or(""), port)
        } else {
            parsed_url.host_str().unwrap_or("").to_string()
        };

        let headers: Vec<(&str, &str)> = vec![("host", &host_str), ("x-amz-date", &datetime)];

        let auth = self.sign_request(method, path, query, &headers, payload_hash);
        Ok(auth)
    }

    /// Put object
    pub async fn put_object(&self, bucket: &str, object_name: &str, data: &[u8]) -> Result<()> {
        info!(
            bucket = %bucket,
            object = %object_name,
            size = data.len(),
            "Putting object to MinIO"
        );

        if bucket.is_empty() || object_name.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Bucket and object name are required",
            ));
        }

        let url = self.build_url(Some(bucket), Some(object_name));
        let payload_hash = {
            let mut hasher = Sha256::new();
            hasher.update(data);
            hex::encode(hasher.finalize())
        };
        let auth_header = self.create_auth_header("PUT", &url, &payload_hash)?;
        let datetime = self.get_datetime_string();

        let response = self
            .client
            .put(&url)
            .header("Authorization", &auth_header)
            .header("x-amz-date", &datetime)
            .header("x-amz-content-sha256", &payload_hash)
            .body(data.to_vec())
            .send()
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("MinIO API request failed: {}", e),
                )
            })?;

        if !response.status().is_success() {
            let status = response.status();
            let error_text = response
                .text()
                .await
                .unwrap_or_else(|_| "Unknown error".to_string());
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("MinIO API error ({}): {}", status, error_text),
            ));
        }

        info!(
            bucket = %bucket,
            object = %object_name,
            size = data.len(),
            "Object uploaded successfully"
        );
        Ok(())
    }

    /// Get object
    pub async fn get_object(&self, bucket: &str, object_name: &str) -> Result<Vec<u8>> {
        info!(
            bucket = %bucket,
            object = %object_name,
            "Getting object from MinIO"
        );

        if bucket.is_empty() || object_name.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Bucket and object name are required",
            ));
        }

        let url = self.build_url(Some(bucket), Some(object_name));
        let payload_hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"; // Empty payload hash
        let auth_header = self.create_auth_header("GET", &url, payload_hash)?;
        let datetime = self.get_datetime_string();

        let response = self
            .client
            .get(&url)
            .header("Authorization", &auth_header)
            .header("x-amz-date", &datetime)
            .header("x-amz-content-sha256", payload_hash)
            .send()
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("MinIO API request failed: {}", e),
                )
            })?;

        if !response.status().is_success() {
            let status = response.status();
            if status == 404 {
                return Err(Error::new(
                    ErrorCode::NotFound,
                    &format!("Object {} not found in bucket {}", object_name, bucket),
                ));
            }
            let error_text = response
                .text()
                .await
                .unwrap_or_else(|_| "Unknown error".to_string());
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("MinIO API error ({}): {}", status, error_text),
            ));
        }

        let data = response
            .bytes()
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("Failed to read response: {}", e),
                )
            })?
            .to_vec();

        info!(
            bucket = %bucket,
            object = %object_name,
            size = data.len(),
            "Object retrieved successfully"
        );
        Ok(data)
    }

    /// Delete object
    pub async fn delete_object(&self, bucket: &str, object_name: &str) -> Result<()> {
        info!(
            bucket = %bucket,
            object = %object_name,
            "Deleting object from MinIO"
        );

        if bucket.is_empty() || object_name.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Bucket and object name are required",
            ));
        }

        let url = self.build_url(Some(bucket), Some(object_name));
        let payload_hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"; // Empty payload hash
        let auth_header = self.create_auth_header("DELETE", &url, payload_hash)?;
        let datetime = self.get_datetime_string();

        let response = self
            .client
            .delete(&url)
            .header("Authorization", &auth_header)
            .header("x-amz-date", &datetime)
            .header("x-amz-content-sha256", payload_hash)
            .send()
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("MinIO API request failed: {}", e),
                )
            })?;

        if !response.status().is_success() && response.status() != 204 {
            let status = response.status();
            if status == 404 {
                // Object not found - consider it deleted
                info!(bucket = %bucket, object = %object_name, "Object not found, considering deleted");
                return Ok(());
            }
            let error_text = response
                .text()
                .await
                .unwrap_or_else(|_| "Unknown error".to_string());
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("MinIO API error ({}): {}", status, error_text),
            ));
        }

        info!(
            bucket = %bucket,
            object = %object_name,
            "Object deleted successfully"
        );
        Ok(())
    }

    /// List objects
    pub async fn list_objects(&self, bucket: &str, prefix: Option<&str>) -> Result<Vec<String>> {
        info!(
            bucket = %bucket,
            prefix = ?prefix,
            "Listing objects from MinIO"
        );

        if bucket.is_empty() {
            return Err(Error::new(ErrorCode::InvalidInput, "Bucket is required"));
        }

        let mut url = self.build_url(Some(bucket), None);
        if let Some(p) = prefix {
            url = format!("{}?prefix={}", url, urlencoding::encode(p));
        }

        let payload_hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"; // Empty payload hash
        let auth_header = self.create_auth_header("GET", &url, payload_hash)?;

        let now = Utc::now();
        let datetime = now.format("%Y%m%dT%H%M%SZ").to_string();

        let response = self
            .client
            .get(&url)
            .header("Authorization", &auth_header)
            .header("x-amz-date", &datetime)
            .header("x-amz-content-sha256", payload_hash)
            .send()
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("MinIO API request failed: {}", e),
                )
            })?;

        if !response.status().is_success() {
            let status = response.status();
            let error_text = response
                .text()
                .await
                .unwrap_or_else(|_| "Unknown error".to_string());
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("MinIO API error ({}): {}", status, error_text),
            ));
        }

        // Parse XML response (S3 ListObjects response is XML)
        let xml_text = response.text().await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to read response: {}", e),
            )
        })?;

        // Simple XML parsing for object keys
        // In production, use proper XML parser like quick-xml
        let mut objects = Vec::new();
        let mut in_key = false;
        let mut current_key = String::new();

        for line in xml_text.lines() {
            if line.contains("<Key>") {
                in_key = true;
                current_key.clear();
            } else if line.contains("</Key>") {
                in_key = false;
                if !current_key.is_empty() {
                    objects.push(current_key.clone());
                }
            } else if in_key {
                current_key.push_str(line.trim());
            }
        }

        info!(
            bucket = %bucket,
            prefix = ?prefix,
            count = objects.len(),
            "Objects listed successfully"
        );
        Ok(objects)
    }

    /// Create bucket
    pub async fn create_bucket(&self, bucket: &str) -> Result<()> {
        info!(bucket = %bucket, "Creating MinIO bucket");

        if bucket.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Bucket name is required",
            ));
        }

        let url = self.build_url(Some(bucket), None);
        let payload_hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"; // Empty payload hash
        let auth_header = self.create_auth_header("PUT", &url, payload_hash)?;
        let datetime = self.get_datetime_string();

        let response = self
            .client
            .put(&url)
            .header("Authorization", &auth_header)
            .header("x-amz-date", &datetime)
            .header("x-amz-content-sha256", payload_hash)
            .send()
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("MinIO API request failed: {}", e),
                )
            })?;

        if !response.status().is_success() {
            let status = response.status();
            // 409 Conflict means bucket already exists, which is OK
            if status == 409 {
                info!(bucket = %bucket, "Bucket already exists");
                return Ok(());
            }
            let error_text = response
                .text()
                .await
                .unwrap_or_else(|_| "Unknown error".to_string());
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("MinIO API error ({}): {}", status, error_text),
            ));
        }

        info!(bucket = %bucket, "Bucket created successfully");
        Ok(())
    }

    /// Delete bucket
    pub async fn delete_bucket(&self, bucket: &str) -> Result<()> {
        info!(bucket = %bucket, "Deleting MinIO bucket");

        if bucket.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Bucket name is required",
            ));
        }

        let url = self.build_url(Some(bucket), None);
        let payload_hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"; // Empty payload hash
        let auth_header = self.create_auth_header("DELETE", &url, payload_hash)?;
        let datetime = self.get_datetime_string();

        let response = self
            .client
            .delete(&url)
            .header("Authorization", &auth_header)
            .header("x-amz-date", &datetime)
            .header("x-amz-content-sha256", payload_hash)
            .send()
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("MinIO API request failed: {}", e),
                )
            })?;

        if !response.status().is_success() && response.status() != 204 {
            let status = response.status();
            if status == 404 {
                info!(bucket = %bucket, "Bucket not found, considering deleted");
                return Ok(());
            }
            let error_text = response
                .text()
                .await
                .unwrap_or_else(|_| "Unknown error".to_string());
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("MinIO API error ({}): {}", status, error_text),
            ));
        }

        info!(bucket = %bucket, "Bucket deleted successfully");
        Ok(())
    }

    /// Health check
    pub async fn health_check(&self) -> Result<()> {
        debug!("Performing MinIO health check");

        // List buckets to check connectivity
        match timeout(Duration::from_secs(5), self.list_buckets()).await {
            Ok(Ok(_)) => {
                debug!("MinIO health check passed");
                Ok(())
            }
            Ok(Err(e)) => {
                warn!(error = %e, "MinIO health check failed");
                Err(e)
            }
            Err(_) => {
                warn!("MinIO health check timeout");
                Err(Error::new(ErrorCode::Timeout, "MinIO health check timeout"))
            }
        }
    }

    /// List buckets (internal method for health check)
    async fn list_buckets(&self) -> Result<Vec<String>> {
        let url = format!("{}/", self.base_url);
        let payload_hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"; // Empty payload hash
        let auth_header = self.create_auth_header("GET", &url, payload_hash)?;
        let datetime = self.get_datetime_string();

        let response = self
            .client
            .get(&url)
            .header("Authorization", &auth_header)
            .header("x-amz-date", &datetime)
            .header("x-amz-content-sha256", payload_hash)
            .send()
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::InternalError,
                    &format!("MinIO API request failed: {}", e),
                )
            })?;

        if !response.status().is_success() {
            let status = response.status();
            let error_text = response
                .text()
                .await
                .unwrap_or_else(|_| "Unknown error".to_string());
            return Err(Error::new(
                ErrorCode::InternalError,
                &format!("MinIO API error ({}): {}", status, error_text),
            ));
        }

        // Parse XML response for buckets
        let xml_text = response.text().await.map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Failed to read response: {}", e),
            )
        })?;

        let mut buckets = Vec::new();
        let mut in_name = false;
        let mut current_name = String::new();

        for line in xml_text.lines() {
            if line.contains("<Name>") {
                in_name = true;
                current_name.clear();
            } else if line.contains("</Name>") {
                in_name = false;
                if !current_name.is_empty() {
                    buckets.push(current_name.clone());
                }
            } else if in_name {
                current_name.push_str(line.trim());
            }
        }

        Ok(buckets)
    }

    /// Ping connection
    pub async fn ping(&self) -> Result<()> {
        self.health_check().await
    }

    /// Generate presigned URL for GET request
    ///
    /// Creates a temporary URL that allows direct access to an object without authentication.
    /// The URL expires after the specified duration.
    ///
    /// # Arguments
    /// * `bucket` - Bucket name
    /// * `object_name` - Object key/path
    /// * `expiration_seconds` - URL expiration time in seconds (max 7 days)
    ///
    /// # Returns
    /// * `Result<String>` - Presigned URL or error
    ///
    /// # Example
    /// ```no_run
    /// # use usc_platform_shared::storage::minio::{MinIOClient, MinIOConfig};
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// # let config = MinIOConfig::default();
    /// # let client = MinIOClient::new(config)?;
    /// let url = client.generate_presigned_url("my-bucket", "path/to/file.txt", 3600).await?;
    /// println!("Download URL: {}", url);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn generate_presigned_url(
        &self,
        bucket: &str,
        object_name: &str,
        expiration_seconds: u64,
    ) -> Result<String> {
        info!(
            bucket = %bucket,
            object = %object_name,
            expiration = expiration_seconds,
            "Generating presigned URL"
        );

        // Validate inputs
        if bucket.is_empty() || object_name.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Bucket and object name are required",
            ));
        }

        // Validate expiration (max 7 days = 604800 seconds)
        const MAX_EXPIRATION_SECS: u64 = 7 * 24 * 60 * 60;
        if expiration_seconds == 0 {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                "Expiration must be greater than 0",
            ));
        }
        if expiration_seconds > MAX_EXPIRATION_SECS {
            return Err(Error::new(
                ErrorCode::InvalidInput,
                &format!(
                    "Expiration too long: {} seconds (max {} seconds / 7 days)",
                    expiration_seconds, MAX_EXPIRATION_SECS
                ),
            ));
        }

        // Calculate expiration timestamp
        let now = Utc::now();
        let expires_at = now + chrono::Duration::seconds(expiration_seconds as i64);
        let date = now.format("%Y%m%d").to_string();
        let datetime = now.format("%Y%m%dT%H%M%SZ").to_string();
        let region = self.config.region.as_deref().unwrap_or("us-east-1");

        // Build URL path
        let path = format!("/{}/{}", bucket, object_name);

        // Build credential scope
        let credential_scope = format!("{}/{}/s3/aws4_request", date, region);
        let credential = format!("{}/{}", self.config.access_key, credential_scope);

        // Build canonical query string for presigned URL
        let mut query_params = [
            ("X-Amz-Algorithm", "AWS4-HMAC-SHA256".to_string()),
            (
                "X-Amz-Credential",
                urlencoding::encode(&credential).to_string(),
            ),
            ("X-Amz-Date", datetime.clone()),
            ("X-Amz-Expires", expiration_seconds.to_string()),
            ("X-Amz-SignedHeaders", "host".to_string()),
        ];

        // Sort query parameters (required for canonical request)
        query_params.sort_by(|a, b| a.0.cmp(b.0));

        // Build canonical query string
        let canonical_query = query_params
            .iter()
            .map(|(k, v)| format!("{}={}", k, v))
            .collect::<Vec<_>>()
            .join("&");

        // Build canonical request
        let host_str = if let Ok(parsed_url) = Url::parse(&self.base_url) {
            if let Some(port) = parsed_url.port() {
                format!("{}:{}", parsed_url.host_str().unwrap_or(""), port)
            } else {
                parsed_url.host_str().unwrap_or("").to_string()
            }
        } else {
            self.config.endpoint.clone()
        };

        let canonical_headers = format!("host:{}", host_str);
        let signed_headers = "host";
        let payload_hash = "UNSIGNED-PAYLOAD";

        let canonical_request = format!(
            "GET\n{}\n{}\n{}\n\n{}\n{}",
            path, canonical_query, canonical_headers, signed_headers, payload_hash
        );

        // Create string to sign
        let canonical_request_hash = {
            let mut hasher = Sha256::new();
            hasher.update(canonical_request.as_bytes());
            hex::encode(hasher.finalize())
        };

        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{}\n{}\n{}",
            datetime, credential_scope, canonical_request_hash
        );

        // Calculate signature
        let aws4_secret = {
            let mut buf = Vec::with_capacity(4 + self.config.secret_key.len());
            buf.extend_from_slice(b"AWS4");
            buf.extend_from_slice(self.config.secret_key.as_bytes());
            buf
        };

        let k_date = {
            let mut mac =
                HmacSha256::new_from_slice(&aws4_secret).expect("HMAC can take key of any size");
            mac.update(date.as_bytes());
            mac.finalize().into_bytes()
        };

        let k_region = {
            let mut mac =
                HmacSha256::new_from_slice(&k_date).expect("HMAC can take key of any size");
            mac.update(region.as_bytes());
            mac.finalize().into_bytes()
        };

        let k_service = {
            let mut mac =
                HmacSha256::new_from_slice(&k_region).expect("HMAC can take key of any size");
            mac.update(b"s3");
            mac.finalize().into_bytes()
        };

        let k_signing = {
            let mut mac =
                HmacSha256::new_from_slice(&k_service).expect("HMAC can take key of any size");
            mac.update(b"aws4_request");
            mac.finalize().into_bytes()
        };

        let signature = {
            let mut mac =
                HmacSha256::new_from_slice(&k_signing).expect("HMAC can take key of any size");
            mac.update(string_to_sign.as_bytes());
            hex::encode(mac.finalize().into_bytes())
        };

        // Build final presigned URL
        let presigned_url = format!(
            "{}{}/{}?{}&X-Amz-Signature={}",
            self.base_url, bucket, object_name, canonical_query, signature
        );

        info!(
            bucket = %bucket,
            object = %object_name,
            expires_at = %expires_at.to_rfc3339(),
            "Presigned URL generated successfully"
        );

        Ok(presigned_url)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_test_client() -> MinIOClient {
        let config = MinIOConfig {
            endpoint: "localhost:9030".to_string(),
            access_key: "minioadmin".to_string(),
            secret_key: "minioadmin".to_string(),
            region: Some("us-east-1".to_string()),
            use_ssl: false,
            timeout: Duration::from_secs(30),
        };
        MinIOClient::new(config).unwrap()
    }

    #[test]
    fn test_client_creation() {
        let client = create_test_client();
        assert_eq!(client.base_url, "http://localhost:9030");
    }

    #[test]
    fn test_client_creation_with_empty_endpoint() {
        let config = MinIOConfig {
            endpoint: "".to_string(),
            access_key: "test".to_string(),
            secret_key: "test".to_string(),
            region: Some("us-east-1".to_string()),
            use_ssl: false,
            timeout: Duration::from_secs(30),
        };
        let result = MinIOClient::new(config);
        assert!(result.is_err());
    }

    #[test]
    fn test_client_creation_with_empty_credentials() {
        let config = MinIOConfig {
            endpoint: "localhost:9030".to_string(),
            access_key: "".to_string(),
            secret_key: "".to_string(),
            region: Some("us-east-1".to_string()),
            use_ssl: false,
            timeout: Duration::from_secs(30),
        };
        let result = MinIOClient::new(config);
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_presigned_url_validation() {
        let client = create_test_client();

        // Test valid expiration
        let result = client
            .generate_presigned_url("test-bucket", "test-object.txt", 3600)
            .await;
        assert!(result.is_ok());

        // Verify URL structure
        if let Ok(url) = result {
            assert!(url.contains("test-bucket"));
            assert!(url.contains("test-object.txt"));
            assert!(url.contains("X-Amz-Algorithm=AWS4-HMAC-SHA256"));
            assert!(url.contains("X-Amz-Credential"));
            assert!(url.contains("X-Amz-Date"));
            assert!(url.contains("X-Amz-Expires=3600"));
            assert!(url.contains("X-Amz-Signature"));
        }
    }

    #[tokio::test]
    async fn test_presigned_url_empty_bucket() {
        let client = create_test_client();
        let result = client
            .generate_presigned_url("", "test-object.txt", 3600)
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_presigned_url_empty_object() {
        let client = create_test_client();
        let result = client.generate_presigned_url("test-bucket", "", 3600).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_presigned_url_zero_expiration() {
        let client = create_test_client();
        let result = client
            .generate_presigned_url("test-bucket", "test-object.txt", 0)
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_presigned_url_expiration_too_long() {
        let client = create_test_client();
        // Try 8 days (max is 7 days)
        let result = client
            .generate_presigned_url("test-bucket", "test-object.txt", 8 * 24 * 60 * 60)
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_presigned_url_max_expiration() {
        let client = create_test_client();
        // Test exactly 7 days (max allowed)
        let result = client
            .generate_presigned_url("test-bucket", "test-object.txt", 7 * 24 * 60 * 60)
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_presigned_url_with_path() {
        let client = create_test_client();
        let result = client
            .generate_presigned_url("test-bucket", "path/to/nested/object.txt", 3600)
            .await;
        assert!(result.is_ok());

        if let Ok(url) = result {
            assert!(url.contains("path/to/nested/object.txt"));
        }
    }
}
