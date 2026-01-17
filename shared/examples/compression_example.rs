//! Example: Compression Middleware
//!
//! Chạy: cargo run --example compression_example

use tracing::info;
use usc_platform_shared::middleware::compression::{CompressionConfig, CompressionMiddleware};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    info!("🗜️  Compression Middleware Example");

    // 1. Create compression config
    let config = CompressionConfig {
        level: 6,
        min_size: 1024,
        content_types: vec![
            "application/json".to_string(),
            "text/html".to_string(),
            "text/plain".to_string(),
        ],
        exclude_paths: vec!["/api/health".to_string()],
        vary_header: true,
        force_compression: false,
    };

    info!("Compression config created");
    info!("Level: {}", config.level);
    info!("Min size: {} bytes", config.min_size);

    // 2. Create middleware
    let middleware = CompressionMiddleware::new(config);
    info!("✅ Compression middleware created");

    // 3. Test compression with small data (should not compress)
    let small_data = b"This is small data";
    let (compressed_small, was_compressed_small) =
        middleware.compress_if_needed("/api/test", "application/json", small_data)?;
    info!(
        "Small data: {} bytes -> {} bytes (compressed: {})",
        small_data.len(),
        compressed_small.len(),
        was_compressed_small
    );

    // 4. Test compression with large data (should compress)
    let large_data: Vec<u8> = (0..5000).map(|i| (i % 256) as u8).collect();
    let (compressed_large, was_compressed_large) =
        middleware.compress_if_needed("/api/test", "application/json", &large_data)?;
    info!(
        "Large data: {} bytes -> {} bytes (compressed: {})",
        large_data.len(),
        compressed_large.len(),
        was_compressed_large
    );

    // 5. Test should_compress
    let should_compress_1 =
        middleware.should_compress("/api/test", "application/json", &large_data);
    info!("Should compress (valid): {}", should_compress_1);

    let should_compress_2 =
        middleware.should_compress("/api/health", "application/json", &large_data);
    info!("Should compress (excluded path): {}", should_compress_2);

    // 6. Get metrics
    let metrics = middleware.get_metrics().await;
    info!("✅ Metrics retrieved");
    info!("Total requests: {}", metrics.total_requests);
    info!("Compressed requests: {}", metrics.compressed_requests);
    info!(
        "Compression ratio: {:.2}%",
        metrics.compression_ratio() * 100.0
    );
    info!("Space saved: {:.2}%", metrics.space_saved_percent());

    Ok(())
}
