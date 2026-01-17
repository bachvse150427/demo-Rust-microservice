//! Integration tests for Kafka operations
//!
//! ⚠️ **KNOWN ISSUE**: Most Kafka integration tests are currently failing due to
//! KafkaAdmin timeout issues with KRaft mode. See `tests/KAFKA_ADMIN_FIX_ATTEMPT.md`
//! and `tests/KAFKA_TEST_RECOMMENDATIONS.md` for details and recommendations.
//!
//! **Current Status**: 1/16 tests passing (6%)
//!
//! **Tests**: Kafka producer, consumer, and admin operations
//!
//! **Run with**:
//! ```bash
//! INTEGRATION_TESTS=true KAFKA_TEST_BROKERS=localhost:9092 \
//!   cargo test --test integration kafka -- --ignored
//! ```

pub mod admin;
pub mod consumer;
pub mod producer;
