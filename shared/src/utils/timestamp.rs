//! Timestamp Conversion Utilities
//!
//! Shared helper functions for converting between `prost_types::Timestamp` and `chrono::DateTime<Utc>`.
//! Used by all services to avoid code duplication in Proto ↔ Domain conversions.
//!
//! ## Overview
//!
//! | Function | Input | Output | Use Case |
//! |----------|-------|--------|----------|
//! | `dt_to_ts` | `DateTime<Utc>` | `Timestamp` | Domain → Proto |
//! | `ts_to_dt` | `Option<Timestamp>` | `Option<DateTime<Utc>>` | Proto → Domain |
//!
//! ## Usage Examples
//!
//! ### Domain → Proto (Response)
//! ```rust,ignore
//! created_at: domain.created_at.map(dt_to_ts),
//! updated_at: Some(dt_to_ts(domain.updated_at)),
//! ```
//!
//! ### Proto → Domain - Optional Field
//! ```rust,ignore
//! created_at: ts_to_dt(proto.created_at),
//! ```
//!
//! ### Proto → Domain - Required Field (with default)
//! ```rust,ignore
//! timestamp: ts_to_dt(proto.timestamp).unwrap_or_else(Utc::now),
//! ```

use chrono::{DateTime, Utc};
use prost_types::Timestamp;
use std::time::{SystemTime, UNIX_EPOCH};

/// Convert `DateTime<Utc>` to `prost_types::Timestamp`
///
/// **Direction**: Domain → Proto
///
/// ## Example
/// ```rust,ignore
/// created_at: Some(dt_to_ts(domain.created_at)),
/// updated_at: domain.updated_at.map(dt_to_ts),
/// ```
#[inline]
pub fn dt_to_ts(dt: DateTime<Utc>) -> Timestamp {
    Timestamp {
        seconds: dt.timestamp(),
        nanos: dt.timestamp_subsec_nanos() as i32,
    }
}

/// Convert `SystemTime` to milliseconds since UNIX epoch
///
/// **Direction**: SystemTime → i64 (milliseconds)
///
/// ## Example
/// ```rust,ignore
/// let now_ms = timestamp_to_millis(SystemTime::now());
/// ```
#[inline]
pub fn timestamp_to_millis(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// Convert milliseconds since UNIX epoch to `prost_types::Timestamp`
///
/// **Direction**: i64 (milliseconds) → Timestamp
///
/// ## Example
/// ```rust,ignore
/// let timestamp = millis_to_timestamp(1700000000000);
/// ```
#[inline]
pub fn millis_to_timestamp(millis: i64) -> Timestamp {
    let seconds = millis / 1000;
    let nanos = ((millis % 1000) * 1_000_000) as i32;
    Timestamp { seconds, nanos }
}

/// Convert `prost_types::Timestamp` to milliseconds since UNIX epoch
///
/// **Direction**: Timestamp → i64 (milliseconds)
///
/// ## Example
/// ```rust,ignore
/// let millis = prost_timestamp_to_millis(&timestamp);
/// ```
#[inline]
pub fn prost_timestamp_to_millis(ts: &Timestamp) -> i64 {
    ts.seconds * 1000 + (ts.nanos / 1_000_000) as i64
}

/// Convert `Option<Timestamp>` to `Option<DateTime<Utc>>`
///
/// **Direction**: Proto → Domain
///
/// ## Example
/// ```rust,ignore
/// // Optional field
/// created_at: ts_to_dt(proto.created_at),
///
/// // Required field (with default)
/// timestamp: ts_to_dt(proto.timestamp).unwrap_or_else(Utc::now),
/// ```
#[inline]
pub fn ts_to_dt(ts: Option<Timestamp>) -> Option<DateTime<Utc>> {
    ts.and_then(|t| DateTime::from_timestamp(t.seconds, t.nanos as u32))
}

// =============================================================================
// Backward compatibility aliases (deprecated, use dt_to_ts/ts_to_dt instead)
// =============================================================================

/// Alias for `dt_to_ts` (backward compatibility)
#[inline]
#[deprecated(since = "0.2.0", note = "Use `dt_to_ts` instead")]
pub fn datetime_to_timestamp(dt: DateTime<Utc>) -> Timestamp {
    dt_to_ts(dt)
}

/// Alias for `ts_to_dt` with unwrap_or_else (backward compatibility)
#[inline]
#[deprecated(
    since = "0.2.0",
    note = "Use `ts_to_dt(x).unwrap_or_else(Utc::now)` instead"
)]
pub fn timestamp_to_datetime(ts: Option<Timestamp>) -> DateTime<Utc> {
    ts_to_dt(ts).unwrap_or_else(Utc::now)
}

/// Alias for `ts_to_dt` (backward compatibility)
#[inline]
#[deprecated(since = "0.2.0", note = "Use `ts_to_dt` instead")]
pub fn timestamp_to_datetime_opt(ts: Option<Timestamp>) -> Option<DateTime<Utc>> {
    ts_to_dt(ts)
}

/// Backward compatibility for reference pattern
#[inline]
#[deprecated(since = "0.2.0", note = "Use `ts_to_dt(Some(ts.clone()))` instead")]
pub fn timestamp_ref_to_datetime(ts: &Timestamp) -> Option<DateTime<Utc>> {
    DateTime::from_timestamp(ts.seconds, ts.nanos as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_roundtrip() {
        let now = Utc::now();
        let ts = dt_to_ts(now);
        let back = ts_to_dt(Some(ts)).unwrap();

        // Allow 1 microsecond difference due to nanosecond truncation
        assert!(
            (now.timestamp_nanos_opt().unwrap() - back.timestamp_nanos_opt().unwrap()).abs() < 1000
        );
    }

    #[test]
    fn test_ts_to_dt_none() {
        let result = ts_to_dt(None);
        assert!(result.is_none());
    }

    #[test]
    fn test_ts_to_dt_some() {
        let ts = Timestamp {
            seconds: 1700000000,
            nanos: 500_000_000,
        };
        let result = ts_to_dt(Some(ts));
        assert!(result.is_some());
        assert_eq!(result.unwrap().timestamp(), 1700000000);
    }

    #[test]
    fn test_required_field_pattern() {
        // Required field pattern: unwrap_or_else
        let result = ts_to_dt(None).unwrap_or_else(Utc::now);
        assert!(result <= Utc::now());
    }

    #[test]
    fn test_timestamp_to_millis() {
        let time = UNIX_EPOCH + std::time::Duration::from_secs(1700000000);
        let millis = timestamp_to_millis(time);
        assert_eq!(millis, 1700000000000);
    }

    #[test]
    fn test_millis_to_timestamp() {
        let millis = 1700000000500; // 1700000000 seconds + 500 milliseconds
        let ts = millis_to_timestamp(millis);
        assert_eq!(ts.seconds, 1700000000);
        assert_eq!(ts.nanos, 500_000_000);
    }

}
