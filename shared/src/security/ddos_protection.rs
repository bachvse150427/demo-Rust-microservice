//! DDoS Protection
//!
//! IP-based rate limiting and blocking for DDoS attack prevention.
//!
//! ## Features
//!
//! - IP-based request tracking with configurable windows
//! - Automatic blocking after threshold exceeded
//! - Manual IP blocking/unblocking
//! - Memory-efficient cleanup of old entries
//! - Thread-safe with RwLock for concurrent access
//!
//! ## Example
//!
//! ```rust
//! use usc_platform_shared::security::DdosProtection;
//! use std::net::{IpAddr, Ipv4Addr};
//!
//! let protection = DdosProtection::default();
//! let ip = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1));
//!
//! // Check if IP is allowed
//! if protection.check_ip(ip) {
//!     // Process request
//! } else {
//!     // Reject request (rate limited or blocked)
//! }
//! ```

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::RwLock;
use std::time::{Duration, Instant};

/// DDoS protection configuration
#[derive(Debug, Clone)]
pub struct DdosConfig {
    /// Maximum requests per IP per window
    pub max_requests_per_ip: u32,
    /// Time window for rate limiting
    pub window_duration: Duration,
    /// Block duration after exceeding limit
    pub block_duration: Duration,
    /// Maximum blocked IPs to track (prevents memory exhaustion)
    pub max_blocked_ips: usize,
}

impl Default for DdosConfig {
    fn default() -> Self {
        Self {
            max_requests_per_ip: 1000,
            window_duration: Duration::from_secs(60),
            block_duration: Duration::from_secs(300), // 5 minutes
            max_blocked_ips: 10000,
        }
    }
}

impl DdosConfig {
    /// Create config for high-traffic services
    pub fn high_traffic() -> Self {
        Self {
            max_requests_per_ip: 5000,
            window_duration: Duration::from_secs(60),
            block_duration: Duration::from_secs(180), // 3 minutes
            max_blocked_ips: 50000,
        }
    }

    /// Create config for sensitive services (stricter limits)
    pub fn strict() -> Self {
        Self {
            max_requests_per_ip: 100,
            window_duration: Duration::from_secs(60),
            block_duration: Duration::from_secs(600), // 10 minutes
            max_blocked_ips: 10000,
        }
    }
}

/// IP request tracking
#[derive(Debug, Clone)]
struct IpTracker {
    count: u32,
    window_start: Instant,
    blocked_until: Option<Instant>,
}

impl IpTracker {
    fn new() -> Self {
        Self {
            count: 1,
            window_start: Instant::now(),
            blocked_until: None,
        }
    }

    fn is_blocked(&self) -> bool {
        if let Some(blocked_until) = self.blocked_until {
            Instant::now() < blocked_until
        } else {
            false
        }
    }

    fn reset_window(&mut self) {
        self.count = 1;
        self.window_start = Instant::now();
    }

    fn increment(&mut self) {
        self.count += 1;
    }

    fn block(&mut self, duration: Duration) {
        self.blocked_until = Some(Instant::now() + duration);
    }

    fn unblock(&mut self) {
        self.blocked_until = None;
    }
}

/// DDoS protection result
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DdosResult {
    /// Request allowed
    Allowed,
    /// Request blocked due to rate limit exceeded
    RateLimited {
        ip: IpAddr,
        block_duration_secs: u64,
    },
    /// Request blocked due to IP being temporarily blocked
    Blocked { ip: IpAddr },
}

impl DdosResult {
    /// Check if request is allowed
    pub fn is_allowed(&self) -> bool {
        matches!(self, DdosResult::Allowed)
    }
}

/// DDoS protection manager
///
/// Thread-safe IP-based rate limiting and blocking.
#[derive(Clone)]
pub struct DdosProtection {
    config: DdosConfig,
    trackers: std::sync::Arc<RwLock<HashMap<IpAddr, IpTracker>>>,
}

impl Default for DdosProtection {
    fn default() -> Self {
        Self::new(DdosConfig::default())
    }
}

impl DdosProtection {
    /// Create new DDoS protection manager
    pub fn new(config: DdosConfig) -> Self {
        Self {
            config,
            trackers: std::sync::Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Check if IP is allowed to make request
    ///
    /// Returns `true` if allowed, `false` if blocked or rate limited.
    pub fn check_ip(&self, ip: IpAddr) -> bool {
        self.check_ip_detailed(ip).is_allowed()
    }

    /// Check if IP is allowed with detailed result
    pub fn check_ip_detailed(&self, ip: IpAddr) -> DdosResult {
        let mut trackers = match self.trackers.write() {
            Ok(guard) => guard,
            Err(e) => {
                tracing::error!("DdosProtection: Failed to acquire write lock: {}", e);
                return DdosResult::Allowed; // Fail open
            }
        };

        // Cleanup old entries if too many blocked IPs
        if trackers.len() > self.config.max_blocked_ips {
            self.cleanup_old_entries(&mut trackers);
        }

        // Check if this is a new IP or existing tracker
        let is_new = !trackers.contains_key(&ip);
        let tracker = trackers.entry(ip).or_insert_with(IpTracker::new);

        // Check if IP is blocked
        if tracker.is_blocked() {
            tracing::warn!(ip = %ip, "Request blocked - IP is temporarily blocked");
            return DdosResult::Blocked { ip };
        }

        // Check if window has expired
        let window_elapsed = tracker.window_start.elapsed();
        if window_elapsed > self.config.window_duration {
            tracker.reset_window();
        } else if !is_new {
            // Only increment if not a new tracker (new tracker already has count=1)
            tracker.increment();
        }

        // Check if limit exceeded
        if tracker.count > self.config.max_requests_per_ip {
            tracker.block(self.config.block_duration);
            tracing::warn!(
                ip = %ip,
                count = tracker.count,
                window_secs = window_elapsed.as_secs(),
                "IP blocked due to excessive requests"
            );
            return DdosResult::RateLimited {
                ip,
                block_duration_secs: self.config.block_duration.as_secs(),
            };
        }

        DdosResult::Allowed
    }

    /// Manually block an IP address
    pub fn block_ip(&self, ip: IpAddr, duration: Duration) -> bool {
        let mut trackers = match self.trackers.write() {
            Ok(guard) => guard,
            Err(e) => {
                tracing::error!("DdosProtection: Failed to acquire write lock: {}", e);
                return false;
            }
        };

        let tracker = trackers.entry(ip).or_insert_with(IpTracker::new);
        tracker.block(duration);

        tracing::info!(ip = %ip, duration_secs = duration.as_secs(), "IP manually blocked");
        true
    }

    /// Unblock an IP address
    pub fn unblock_ip(&self, ip: IpAddr) -> bool {
        let mut trackers = match self.trackers.write() {
            Ok(guard) => guard,
            Err(e) => {
                tracing::error!("DdosProtection: Failed to acquire write lock: {}", e);
                return false;
            }
        };

        if let Some(tracker) = trackers.get_mut(&ip) {
            tracker.unblock();
            tracing::info!(ip = %ip, "IP manually unblocked");
            true
        } else {
            false
        }
    }

    /// Get statistics for an IP
    pub fn get_ip_stats(&self, ip: IpAddr) -> Option<IpStats> {
        let trackers = self.trackers.read().ok()?;
        trackers.get(&ip).map(|t| IpStats {
            request_count: t.count,
            is_blocked: t.is_blocked(),
            window_elapsed_secs: t.window_start.elapsed().as_secs(),
        })
    }

    /// Cleanup old entries to prevent memory leak
    fn cleanup_old_entries(&self, trackers: &mut HashMap<IpAddr, IpTracker>) {
        let max_age = self.config.window_duration + self.config.block_duration;

        trackers.retain(|_, tracker| {
            // Keep if blocked or recently active
            tracker.is_blocked() || tracker.window_start.elapsed() < max_age
        });

        tracing::debug!(
            remaining_ips = trackers.len(),
            "Cleaned up old DDoS protection entries"
        );
    }

    /// Get total number of tracked IPs
    pub fn tracked_ips_count(&self) -> usize {
        self.trackers.read().map(|t| t.len()).unwrap_or(0)
    }

    /// Get number of blocked IPs
    pub fn blocked_ips_count(&self) -> usize {
        self.trackers
            .read()
            .map(|t| t.values().filter(|tracker| tracker.is_blocked()).count())
            .unwrap_or(0)
    }

    /// Get configuration
    pub fn config(&self) -> &DdosConfig {
        &self.config
    }
}

/// IP statistics
#[derive(Debug, Clone)]
pub struct IpStats {
    /// Number of requests in current window
    pub request_count: u32,
    /// Whether IP is currently blocked
    pub is_blocked: bool,
    /// Seconds elapsed since window start
    pub window_elapsed_secs: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    fn create_test_config() -> DdosConfig {
        DdosConfig {
            max_requests_per_ip: 10,
            window_duration: Duration::from_secs(1),
            block_duration: Duration::from_secs(2),
            max_blocked_ips: 100,
        }
    }

    #[test]
    fn test_ddos_protection_allows_normal_traffic() {
        let protection = DdosProtection::new(create_test_config());
        let ip = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1));

        // Should allow first 10 requests
        for _ in 0..10 {
            assert!(protection.check_ip(ip));
        }
    }

    #[test]
    fn test_ddos_protection_blocks_excessive_requests() {
        let protection = DdosProtection::new(create_test_config());
        let ip = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 2));

        // Exceed limit
        for _ in 0..10 {
            let _ = protection.check_ip(ip);
        }

        // 11th request should be blocked
        let result = protection.check_ip_detailed(ip);
        assert!(matches!(result, DdosResult::RateLimited { .. }));
    }

    #[test]
    fn test_ddos_protection_manual_block() {
        let protection = DdosProtection::new(create_test_config());
        let ip = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 3));

        // Manually block IP
        assert!(protection.block_ip(ip, Duration::from_secs(10)));

        // Should be blocked
        let result = protection.check_ip_detailed(ip);
        assert!(matches!(result, DdosResult::Blocked { .. }));
    }

    #[test]
    fn test_ddos_protection_manual_unblock() {
        let protection = DdosProtection::new(create_test_config());
        let ip = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 4));

        // Block and unblock
        protection.block_ip(ip, Duration::from_secs(10));
        protection.unblock_ip(ip);

        // Should be allowed
        assert!(protection.check_ip(ip));
    }

    #[test]
    fn test_ddos_protection_stats() {
        let protection = DdosProtection::new(create_test_config());
        let ip = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 5));

        // Make some requests
        for _ in 0..5 {
            let _ = protection.check_ip(ip);
        }

        // Check stats
        let stats = protection.get_ip_stats(ip);
        assert!(stats.is_some());
        let stats = stats.unwrap();
        assert_eq!(stats.request_count, 5);
        assert!(!stats.is_blocked);
    }

    #[test]
    fn test_ddos_protection_counts() {
        let protection = DdosProtection::new(create_test_config());
        let ip1 = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 6));
        let ip2 = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 7));

        // Track some IPs
        let _ = protection.check_ip(ip1);
        let _ = protection.check_ip(ip2);

        assert_eq!(protection.tracked_ips_count(), 2);
        assert_eq!(protection.blocked_ips_count(), 0);

        // Block one IP
        for _ in 0..11 {
            let _ = protection.check_ip(ip1);
        }

        assert_eq!(protection.blocked_ips_count(), 1);
    }

    #[test]
    fn test_ddos_result_is_allowed() {
        assert!(DdosResult::Allowed.is_allowed());
        assert!(!DdosResult::Blocked {
            ip: IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1))
        }
        .is_allowed());
        assert!(!DdosResult::RateLimited {
            ip: IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1)),
            block_duration_secs: 60
        }
        .is_allowed());
    }

    #[test]
    fn test_ddos_config_presets() {
        let default = DdosConfig::default();
        assert_eq!(default.max_requests_per_ip, 1000);

        let high_traffic = DdosConfig::high_traffic();
        assert_eq!(high_traffic.max_requests_per_ip, 5000);

        let strict = DdosConfig::strict();
        assert_eq!(strict.max_requests_per_ip, 100);
    }
}
