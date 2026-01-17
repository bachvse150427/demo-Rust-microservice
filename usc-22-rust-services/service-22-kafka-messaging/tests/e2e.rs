//! E2E tests runner
//!
//! This file includes all E2E tests from tests/e2e/ directory

#[path = "e2e/workflows/mod.rs"]
mod workflows;

// Re-export helpers from integration module
#[path = "helpers/mod.rs"]
pub mod helpers;
