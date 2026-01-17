//! Kafka Messaging Service Library
//!
//! Core library for the Kafka Messaging microservice.

pub mod api;
pub mod application;
pub mod infrastructure;

// Generated gRPC code
#[allow(clippy::large_enum_variant)]
pub mod generated {
    pub mod usc {
        pub mod common {
            pub mod v1 {
                include!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/src/generated/usc.common.v1.rs"
                ));
            }
        }

        pub mod kafka {
            pub mod v1 {
                include!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/src/generated/usc.kafka.v1.rs"
                ));
            }
        }

        pub mod health {
            pub mod v1 {
                include!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/src/generated/usc.health.v1.rs"
                ));
            }
        }
    }
}

// Re-export for convenience
pub use generated::usc;

pub use application::app::Application;
