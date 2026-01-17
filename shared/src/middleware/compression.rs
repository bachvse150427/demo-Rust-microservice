//! Compression middleware
//!
//! Gzip compression với configurable levels, content-type filtering, và metrics.

use crate::errors::{Error, ErrorCode, Result};
use flate2::write::GzEncoder;
use flate2::Compression;
use std::io::Write;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{debug, trace};

/// Compression configuration
#[derive(Debug, Clone)]
pub struct CompressionConfig {
    pub level: u32,
    pub min_size: usize,
    pub content_types: Vec<String>,
    pub exclude_paths: Vec<String>,
    pub vary_header: bool,
    pub force_compression: bool,
}

impl Default for CompressionConfig {
    fn default() -> Self {
        Self {
            level: 6,       // Default compression level
            min_size: 1024, // 1KB minimum
            content_types: vec![
                "text/plain".to_string(),
                "text/html".to_string(),
                "text/css".to_string(),
                "text/javascript".to_string(),
                "application/json".to_string(),
                "application/xml".to_string(),
                "application/javascript".to_string(),
            ],
            exclude_paths: vec![],
            vary_header: true,
            force_compression: false,
        }
    }
}

/// Compression metrics
#[derive(Debug, Clone, Default)]
pub struct CompressionMetrics {
    pub total_requests: u64,
    pub compressed_requests: u64,
    pub total_bytes: u64,
    pub compressed_bytes: u64,
}

impl CompressionMetrics {
    /// Calculate compression ratio
    pub fn compression_ratio(&self) -> f64 {
        if self.total_bytes == 0 {
            return 0.0;
        }
        self.compressed_bytes as f64 / self.total_bytes as f64
    }

    /// Calculate space saved percentage
    pub fn space_saved_percent(&self) -> f64 {
        if self.total_bytes == 0 {
            return 0.0;
        }
        let saved = self.total_bytes.saturating_sub(self.compressed_bytes);
        (saved as f64 / self.total_bytes as f64) * 100.0
    }
}

/// Compression middleware
pub struct CompressionMiddleware {
    config: CompressionConfig,
    metrics: Arc<RwLock<CompressionMetrics>>,
}

impl CompressionMiddleware {
    /// Create a new compression middleware
    pub fn new(config: CompressionConfig) -> Self {
        Self {
            config,
            metrics: Arc::new(RwLock::new(CompressionMetrics::default())),
        }
    }

    /// Compress data
    pub fn compress(&self, data: &[u8]) -> Result<Vec<u8>> {
        if data.len() < self.config.min_size {
            trace!(size = data.len(), "Data too small to compress");
            return Ok(data.to_vec());
        }

        let compression_level = Compression::new(self.config.level.min(9));
        let mut encoder = GzEncoder::new(Vec::new(), compression_level);

        encoder.write_all(data).map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Compression failed: {}", e),
            )
        })?;

        let compressed = encoder.finish().map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                &format!("Compression finish failed: {}", e),
            )
        })?;

        debug!(
            original_size = data.len(),
            compressed_size = compressed.len(),
            ratio = compressed.len() as f64 / data.len() as f64,
            "Data compressed"
        );

        // Update metrics
        self.update_metrics(true, data.len() as u64, compressed.len() as u64);

        Ok(compressed)
    }

    /// Check if data should be compressed
    pub fn should_compress(&self, path: &str, content_type: &str, data: &[u8]) -> bool {
        // Check minimum size
        if data.len() < self.config.min_size {
            return false;
        }

        // Check excluded paths
        for excluded_path in &self.config.exclude_paths {
            if path.starts_with(excluded_path) {
                return false;
            }
        }

        // Check content type
        if !self.config.content_types.is_empty() {
            let should_compress = self
                .config
                .content_types
                .iter()
                .any(|ct| content_type.contains(ct));
            if !should_compress && !self.config.force_compression {
                return false;
            }
        }

        true
    }

    /// Compress if needed
    pub fn compress_if_needed(
        &self,
        path: &str,
        content_type: &str,
        data: &[u8],
    ) -> Result<(Vec<u8>, bool)> {
        if self.should_compress(path, content_type, data) {
            let compressed = self.compress(data)?;
            Ok((compressed, true))
        } else {
            self.update_metrics(false, data.len() as u64, data.len() as u64);
            Ok((data.to_vec(), false))
        }
    }

    /// Get compression metrics
    pub async fn get_metrics(&self) -> CompressionMetrics {
        self.metrics.read().await.clone()
    }

    /// Reset metrics
    pub async fn reset_metrics(&self) {
        let mut metrics = self.metrics.write().await;
        *metrics = CompressionMetrics::default();
    }

    fn update_metrics(&self, compressed: bool, original_size: u64, compressed_size: u64) {
        if let Ok(mut metrics) = self.metrics.try_write() {
            metrics.total_requests += 1;
            metrics.total_bytes += original_size;

            if compressed {
                metrics.compressed_requests += 1;
                metrics.compressed_bytes += compressed_size;
            } else {
                metrics.compressed_bytes += original_size;
            }
        }
    }

    /// Get compression level
    pub fn level(&self) -> u32 {
        self.config.level
    }

    /// Get minimum size
    pub fn min_size(&self) -> usize {
        self.config.min_size
    }
}

impl Default for CompressionMiddleware {
    fn default() -> Self {
        Self::new(CompressionConfig::default())
    }
}

/// Compression validator
pub struct CompressionValidator {
    config: CompressionConfig,
}

impl CompressionValidator {
    /// Create a new compression validator
    pub fn new(config: CompressionConfig) -> Self {
        Self { config }
    }

    /// Validate if compression should be applied
    pub fn validate(&self, path: &str, content_type: &str, data: &[u8]) -> bool {
        if data.len() < self.config.min_size {
            return false;
        }

        for excluded_path in &self.config.exclude_paths {
            if path.starts_with(excluded_path) {
                return false;
            }
        }

        if !self.config.content_types.is_empty() {
            let should_compress = self
                .config
                .content_types
                .iter()
                .any(|ct| content_type.contains(ct));
            if !should_compress && !self.config.force_compression {
                return false;
            }
        }

        true
    }
}

/// Compression config builder
pub struct CompressionConfigBuilder {
    config: CompressionConfig,
}

impl CompressionConfigBuilder {
    /// Create a new builder
    pub fn new() -> Self {
        Self {
            config: CompressionConfig::default(),
        }
    }

    /// Set compression level (0-9)
    pub fn with_level(mut self, level: u32) -> Self {
        self.config.level = level.min(9);
        self
    }

    /// Set minimum size for compression
    pub fn with_min_size(mut self, min_size: usize) -> Self {
        self.config.min_size = min_size;
        self
    }

    /// Add content type to compress
    pub fn with_content_type(mut self, content_type: String) -> Self {
        self.config.content_types.push(content_type);
        self
    }

    /// Set content types
    pub fn with_content_types(mut self, content_types: Vec<String>) -> Self {
        self.config.content_types = content_types;
        self
    }

    /// Add excluded path
    pub fn with_exclude_path(mut self, path: String) -> Self {
        self.config.exclude_paths.push(path);
        self
    }

    /// Set excluded paths
    pub fn with_exclude_paths(mut self, paths: Vec<String>) -> Self {
        self.config.exclude_paths = paths;
        self
    }

    /// Set vary header
    pub fn with_vary_header(mut self, vary: bool) -> Self {
        self.config.vary_header = vary;
        self
    }

    /// Set force compression
    pub fn with_force_compression(mut self, force: bool) -> Self {
        self.config.force_compression = force;
        self
    }

    /// Build configuration
    pub fn build(self) -> CompressionConfig {
        self.config
    }
}

impl Default for CompressionConfigBuilder {
    fn default() -> Self {
        Self::new()
    }
}
