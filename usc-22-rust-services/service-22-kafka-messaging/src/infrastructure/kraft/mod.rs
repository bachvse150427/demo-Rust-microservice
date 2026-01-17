//! KRaft (Kafka Raft) integration helpers
//!
//! KRaft mode support for Kafka cluster management.
//!
//! ## TODO: Implementation Tasks
//!
//! ### 1. KRaft Mode Configuration
//! - [ ] Configure KRaft mode (Kafka Raft consensus, không cần ZooKeeper)
//! - [ ] KRaft quorum management
//! - [ ] KRaft metadata management
//!
//! ### 2. KRaft Cluster Management
//! - [ ] Monitor KRaft quorum status
//! - [ ] Handle KRaft quorum failures
//! - [ ] KRaft leader election
//!
//! ### 3. KRaft Migration (if needed)
//! - [ ] Migrate from ZooKeeper to KRaft (if applicable)
//! - [ ] KRaft cluster initialization
//!
//! **Note**: KRaft integration is service-specific for Kafka cluster management.
//! Uses KRaft mode (Kafka 3.7+) for consensus, không cần ZooKeeper.

pub mod cluster;
pub mod metadata;
pub mod quorum;

// Re-export commonly-used KRaft symbols under `crate::infrastructure::kraft`
pub use self::cluster::ClusterManager;
pub use self::metadata::{ClusterMetadata, MetadataManager};
pub use self::quorum::{QuorumMonitor, QuorumStatus};
