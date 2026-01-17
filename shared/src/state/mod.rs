//! Distributed State Management
//!
//! Cross-service state consistency via Kafka events and Redis distributed locks.
//!
//! ## Features
//!
//! - Event-driven state synchronization via Kafka
//! - Distributed locks via Redis for conflict resolution
//! - Eventual consistency with retry mechanisms
//! - Version vectors for conflict detection
//!
//! ## Architecture
//!
//! ```text
//! Service A                    Kafka                    Service B
//!    │                           │                          │
//!    ├── StateChange ──────────► │ ◄─────── Subscribe ──────┤
//!    │                           │                          │
//!    │                           ├── StateChangeEvent ─────►│
//!    │                           │                          │
//!    │◄── AckEvent ──────────────┤ ◄─────── Ack ────────────┤
//! ```

pub mod distributed_lock;
pub mod state_event;
pub mod state_manager;
pub mod version_vector;

pub use distributed_lock::*;
pub use state_event::*;
pub use state_manager::*;
pub use version_vector::*;
