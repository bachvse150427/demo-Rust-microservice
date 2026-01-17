//! Unit tests for middleware modules (compression)

use usc_platform_shared::middleware::compression::{
    CompressionConfig, CompressionMetrics, CompressionMiddleware,
};

#[test]
fn test_compression_config_default() {
    let config = CompressionConfig::default();
    assert_eq!(config.level, 6);
    assert_eq!(config.min_size, 1024);
    assert!(config
        .content_types
        .contains(&"application/json".to_string()));
    assert!(config.vary_header);
    assert!(!config.force_compression);
}

#[test]
fn test_compression_config_new() {
    let config = CompressionConfig {
        level: 9,
        min_size: 512,
        content_types: vec!["text/html".to_string()],
        exclude_paths: vec!["/api".to_string()],
        vary_header: false,
        force_compression: true,
    };

    assert_eq!(config.level, 9);
    assert_eq!(config.min_size, 512);
    assert_eq!(config.content_types.len(), 1);
    assert_eq!(config.exclude_paths.len(), 1);
    assert!(!config.vary_header);
    assert!(config.force_compression);
}

#[test]
fn test_compression_middleware_new() {
    let config = CompressionConfig::default();
    let _middleware = CompressionMiddleware::new(config);
    // Just verify it can be created
}

#[test]
fn test_compression_middleware_default() {
    let _middleware = CompressionMiddleware::default();
    // Just verify it can be created
}

#[test]
fn test_compression_metrics_default() {
    let metrics = CompressionMetrics::default();
    assert_eq!(metrics.total_requests, 0);
    assert_eq!(metrics.compressed_requests, 0);
    assert_eq!(metrics.total_bytes, 0);
    assert_eq!(metrics.compressed_bytes, 0);
}

#[test]
fn test_compression_metrics_compression_ratio() {
    let metrics = CompressionMetrics {
        total_bytes: 1000,
        compressed_bytes: 500,
        ..Default::default()
    };

    assert_eq!(metrics.compression_ratio(), 0.5);
}

#[test]
fn test_compression_metrics_compression_ratio_zero() {
    let metrics = CompressionMetrics::default();
    assert_eq!(metrics.compression_ratio(), 0.0);
}

#[test]
fn test_compression_metrics_space_saved_percent() {
    let metrics = CompressionMetrics {
        total_bytes: 1000,
        compressed_bytes: 500,
        ..Default::default()
    };

    assert_eq!(metrics.space_saved_percent(), 50.0);
}

#[test]
fn test_compression_metrics_space_saved_percent_zero() {
    let metrics = CompressionMetrics::default();
    assert_eq!(metrics.space_saved_percent(), 0.0);
}

#[test]
fn test_compression_compress_small_data() {
    let middleware = CompressionMiddleware::default();
    let data = b"small";
    let result = middleware.compress(data);
    assert!(result.is_ok());
    // Small data should not be compressed
    assert_eq!(result.unwrap().len(), data.len());
}

#[test]
fn test_compression_compress_large_data() {
    let middleware = CompressionMiddleware::default();
    // Create data larger than min_size (1024)
    let data: Vec<u8> = (0..2000).map(|i| (i % 256) as u8).collect();
    let result = middleware.compress(&data);
    assert!(result.is_ok());
    let compressed = result.unwrap();
    // Compressed data should be smaller or equal
    assert!(compressed.len() <= data.len());
}

#[test]
fn test_compression_should_compress() {
    let config = CompressionConfig {
        level: 6,
        min_size: 1024,
        content_types: vec!["application/json".to_string()],
        exclude_paths: vec!["/api/excluded".to_string()],
        vary_header: true,
        force_compression: false,
    };

    let middleware = CompressionMiddleware::new(config);

    // Create test data
    let large_data: Vec<u8> = (0..2000).map(|i| (i % 256) as u8).collect();
    let small_data: Vec<u8> = (0..100).map(|i| (i % 256) as u8).collect();

    // Test with valid content type and large data
    assert!(middleware.should_compress("/api/test", "application/json", &large_data));

    // Test with excluded path
    assert!(!middleware.should_compress("/api/excluded", "application/json", &large_data));

    // Test with small size
    assert!(!middleware.should_compress("/api/test", "application/json", &small_data));
}
