//! Configuration module
//!
//! Re-export configuration from shared library and provide service-specific helpers.

// Re-export specific config symbols from shared library
pub use usc_platform_shared::config::{load_config, validate_config, Config};

/// Load and validate configuration for Kafka Messaging service
pub fn load_kafka_config() -> Result<Config, Box<dyn std::error::Error>> {
    let config = load_config()?;
    validate_config(&config)?;
    Ok(config)
}

// Re-export logging/tracing setup from shared via infrastructure config module
// so callers use `crate::infrastructure::config::setup_logging` or re-exported by
// the top-level `infrastructure` module (preserves shared → infrastructure → application flow).
pub use usc_platform_shared::logging::setup_logging;
pub use usc_platform_shared::tracing::setup_tracing;
