//! Logging setup
//!
//! Configure structured logging với tracing.

use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

/// Setup logging system với service name
///
/// # Arguments
/// * `service_name` - Name of the service for logging context
///
/// # Example
/// ```no_run
/// use usc_platform_shared::logging::setup_logging;
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// setup_logging("service-02-auth")?;
/// # Ok(())
/// # }
/// ```
pub fn setup_logging(service_name: &str) -> Result<(), Box<dyn std::error::Error>> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer().with_target(true).json())
        .init();

    tracing::info!(service = service_name, "Logging initialized");

    Ok(())
}
