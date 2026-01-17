//! Middleware - Rate limiting, circuit breaker, retry logic.
//! Uses shared library components.

pub use usc_platform_shared::middleware::{
    circuit_breaker::{CircuitBreaker, CircuitState},
    compression::{
        CompressionConfig, CompressionConfigBuilder, CompressionMetrics, CompressionMiddleware,
        CompressionValidator,
    },
    cors::{CorsConfig, CorsMiddleware},
    rate_limit::RateLimiterMiddleware,
    recovery::{RecoveryError, RecoveryHandler},
    retry::{RetryConfig, RetryError, RetryExecutor},
    timeout::{TimeoutError, TimeoutExecutor},
};
