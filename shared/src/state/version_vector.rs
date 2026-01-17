//! Version Vector for Conflict Detection
//!
//! Implements version vectors for detecting concurrent updates
//! and resolving conflicts in distributed state.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Version vector for tracking causality
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct VersionVector {
    /// Node ID -> version counter
    versions: HashMap<String, u64>,
}

impl VersionVector {
    /// Create empty version vector
    pub fn new() -> Self {
        Self::default()
    }

    /// Increment version for a node
    pub fn increment(&mut self, node_id: &str) {
        let counter = self.versions.entry(node_id.to_string()).or_insert(0);
        *counter += 1;
    }

    /// Get version for a node
    pub fn get(&self, node_id: &str) -> u64 {
        self.versions.get(node_id).copied().unwrap_or(0)
    }

    /// Merge with another version vector (take max of each)
    pub fn merge(&mut self, other: &VersionVector) {
        for (node_id, &version) in &other.versions {
            let current = self.versions.entry(node_id.clone()).or_insert(0);
            *current = (*current).max(version);
        }
    }

    /// Check if this vector happens-before another
    pub fn happens_before(&self, other: &VersionVector) -> bool {
        let mut dominated = false;

        // Check all keys in self
        for (node_id, &version) in &self.versions {
            let other_version = other.get(node_id);
            if version > other_version {
                return false; // self has higher version
            }
            if version < other_version {
                dominated = true;
            }
        }

        // Check keys only in other
        for (node_id, &version) in &other.versions {
            if !self.versions.contains_key(node_id) && version > 0 {
                dominated = true;
            }
        }

        dominated
    }

    /// Check if vectors are concurrent (neither happens-before the other)
    pub fn is_concurrent(&self, other: &VersionVector) -> bool {
        !self.happens_before(other) && !other.happens_before(self) && self != other
    }

    /// Convert to bytes for storage
    pub fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).unwrap_or_default()
    }

    /// Create from bytes
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        serde_json::from_slice(bytes).ok()
    }
}

/// Conflict resolution strategy
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConflictStrategy {
    /// Last write wins (based on timestamp)
    #[default]
    LastWriteWins,
    /// First write wins
    FirstWriteWins,
    /// Higher version wins
    HigherVersionWins,
    /// Custom merge function required
    CustomMerge,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_version_vector_increment() {
        let mut vv = VersionVector::new();
        vv.increment("node1");
        vv.increment("node1");
        vv.increment("node2");

        assert_eq!(vv.get("node1"), 2);
        assert_eq!(vv.get("node2"), 1);
        assert_eq!(vv.get("node3"), 0);
    }

    #[test]
    fn test_version_vector_merge() {
        let mut vv1 = VersionVector::new();
        vv1.increment("node1");
        vv1.increment("node1");

        let mut vv2 = VersionVector::new();
        vv2.increment("node1");
        vv2.increment("node2");
        vv2.increment("node2");

        vv1.merge(&vv2);

        assert_eq!(vv1.get("node1"), 2);
        assert_eq!(vv1.get("node2"), 2);
    }

    #[test]
    fn test_happens_before() {
        let mut vv1 = VersionVector::new();
        vv1.increment("node1");

        let mut vv2 = VersionVector::new();
        vv2.increment("node1");
        vv2.increment("node1");

        assert!(vv1.happens_before(&vv2));
        assert!(!vv2.happens_before(&vv1));
    }

    #[test]
    fn test_concurrent() {
        let mut vv1 = VersionVector::new();
        vv1.increment("node1");

        let mut vv2 = VersionVector::new();
        vv2.increment("node2");

        assert!(vv1.is_concurrent(&vv2));
    }

    #[test]
    fn test_serialization() {
        let mut vv = VersionVector::new();
        vv.increment("node1");
        vv.increment("node2");

        let bytes = vv.to_bytes();
        let restored = VersionVector::from_bytes(&bytes).unwrap();

        assert_eq!(vv, restored);
    }
}
