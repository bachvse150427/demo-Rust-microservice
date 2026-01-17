//! Generated code from Protocol Buffers
//!
//! This module contains all generated code from proto files.

// Common module at root level (for super::super::super::common paths in generated code)
pub mod common {
    pub mod v1 {
        include!("usc.common.v1.rs");
    }
}

pub mod usc {
    pub mod kafka {
        pub mod v1 {
            include!("usc.kafka.v1.rs");
        }
    }

    pub mod health {
        pub mod v1 {
            include!("usc.health.v1.rs");
        }
    }
}

// Re-export for convenience in application code
pub use usc::health;
pub use usc::kafka;
