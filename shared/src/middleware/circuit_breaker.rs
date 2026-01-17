//! Circuit breaker middleware
//!
//! Failure threshold, half-open state, automatic recovery.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Circuit breaker state
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    Closed,   // Normal operation
    Open,     // Failing, reject requests
    HalfOpen, // Testing if service recovered
}

/// Internal state for circuit breaker
/// Combined into single struct to reduce lock contention
#[derive(Debug)]
struct CircuitBreakerState {
    state: CircuitState,
    failure_count: usize,
    success_count: usize,
    last_failure: Option<Instant>,
}

impl CircuitBreakerState {
    fn new() -> Self {
        Self {
            state: CircuitState::Closed,
            failure_count: 0,
            success_count: 0,
            last_failure: None,
        }
    }
}

/// Circuit breaker
pub struct CircuitBreaker {
    // Single Mutex for all state to reduce lock contention
    state: Arc<Mutex<CircuitBreakerState>>,
    failure_threshold: usize,
    timeout: Duration,
    half_open_success_threshold: usize,
}

impl CircuitBreaker {
    /// Create new circuit breaker
    pub fn new(
        failure_threshold: usize,
        timeout: Duration,
        half_open_success_threshold: usize,
    ) -> Self {
        CircuitBreaker {
            state: Arc::new(Mutex::new(CircuitBreakerState::new())),
            failure_threshold,
            timeout,
            half_open_success_threshold,
        }
    }

    /// Check if request is allowed
    pub fn is_open(&self) -> bool {
        // Handle lock poisoning gracefully - if lock is poisoned, assume closed (fail closed)
        let state = match self.state.lock() {
            Ok(guard) => guard,
            Err(_) => {
                tracing::error!(
                    "CircuitBreaker: Lock poisoned on is_open, assuming closed (fail closed)"
                );
                return false; // Fail closed - assume circuit is closed if lock is poisoned
            }
        };
        state.state == CircuitState::Open
    }

    /// Record success
    pub fn record_success(&self) {
        // Handle lock poisoning gracefully - if lock is poisoned, log and skip
        let mut state = match self.state.lock() {
            Ok(guard) => guard,
            Err(_) => {
                tracing::error!("CircuitBreaker: Lock poisoned on record_success, skipping");
                return;
            }
        };
        match state.state {
            CircuitState::HalfOpen => {
                state.success_count += 1;
                if state.success_count >= self.half_open_success_threshold {
                    state.state = CircuitState::Closed;
                    state.success_count = 0;
                    state.failure_count = 0;
                }
            }
            CircuitState::Closed => {
                state.failure_count = 0;
            }
            _ => {}
        }
    }

    /// Record failure
    pub fn record_failure(&self) {
        // Handle lock poisoning gracefully - if lock is poisoned, log and skip
        let mut state = match self.state.lock() {
            Ok(guard) => guard,
            Err(_) => {
                tracing::error!("CircuitBreaker: Lock poisoned on record_failure, skipping");
                return;
            }
        };
        match state.state {
            CircuitState::Closed | CircuitState::HalfOpen => {
                state.failure_count += 1;
                state.last_failure = Some(Instant::now());
                if state.failure_count >= self.failure_threshold {
                    state.state = CircuitState::Open;
                }
            }
            CircuitState::Open => {
                // Check if timeout has passed
                if let Some(last_failure) = state.last_failure {
                    if last_failure.elapsed() >= self.timeout {
                        state.state = CircuitState::HalfOpen;
                        state.success_count = 0;
                    }
                }
            }
        }
    }
}
