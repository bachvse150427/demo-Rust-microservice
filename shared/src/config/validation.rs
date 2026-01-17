//! Configuration validation
//!
//! Validates configuration values.

use crate::config::Config;

/// Validate configuration
pub fn validate_config(config: &Config) -> Result<(), String> {
    // Validate token secret length
    if config.auth.secret.len() < 32 {
        return Err("TOKEN_SECRET must be at least 32 characters".to_string());
    }

    // Validate ScyllaDB configuration
    if config.database.nodes.is_empty() {
        return Err("ScyllaDB nodes must be specified".to_string());
    }
    if config.database.keyspace.is_empty() {
        return Err("ScyllaDB keyspace must be specified".to_string());
    }

    // Validate log level
    let valid_levels = ["trace", "debug", "info", "warn", "error"];
    if !valid_levels.contains(&config.logging.level.as_str()) {
        return Err(format!("Invalid log level: {}", config.logging.level));
    }

    // Validate metrics port range (u16: 0-65535)
    if config.metrics.port < 1024 {
        return Err("Metrics port must be at least 1024".to_string());
    }
    // Port is u16, so max is automatically 65535

    Ok(())
}
