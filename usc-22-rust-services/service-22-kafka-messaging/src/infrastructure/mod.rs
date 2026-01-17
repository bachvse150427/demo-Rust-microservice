//! Infrastructure Layer
//!
//! Re-export shared library components and custom infrastructure.
//!
//! **Note**: Service-22 is the event streaming infrastructure with KRaft mode, Schema Registry, DLQ, stream processing.
//!
//! Convenience re-exports: expose commonly-used shared infra types here so
//! application code can reference `crate::infrastructure::MetricsRegistry` etc.
//! This keeps the rest of the service code consistent and allows swapping
//! implementations via this single module if desired.

pub mod auth;
pub mod cache;
pub mod clients;
pub mod config;
pub mod constants;
pub mod database;
pub mod errors;
pub mod health;
pub mod kafka;
pub mod kraft;
pub mod metrics;
pub mod middleware;
pub mod notifications;
pub mod security;
pub mod utils;
pub mod validation;

// Re-exports are provided by the `infrastructure/*` submodules below.
// Enforce import flow: shared → infrastructure → application.
// Re-export specific items from submodules for explicit imports (`*` globs).
// Enforce the intended flow: shared → infrastructure → application,API,cmd.
pub use self::auth::*;
pub use self::cache::*;
pub use self::clients::*;
pub use self::config::*;
pub use self::constants::*;
pub use self::database::*;
pub use self::errors::*;
pub use self::health::*;
pub use self::kafka::*;
pub use self::kraft::*;
pub use self::metrics::*;
pub use self::middleware::*;
pub use self::notifications::*;
pub use self::security::*;
pub use self::utils::*;
pub use self::validation::*;
