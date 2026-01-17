//! Test fixtures
//!
//! Database fixtures, mock data, test helpers.

use uuid::Uuid;

/// Test user fixture
pub struct TestUser {
    pub id: String,
    pub email: String,
    pub name: String,
}

impl TestUser {
    /// Create test user
    pub fn new() -> Self {
        TestUser {
            id: Uuid::new_v4().to_string(),
            email: format!("test{}@example.com", Uuid::new_v4()),
            name: "Test User".to_string(),
        }
    }
}

impl Default for TestUser {
    fn default() -> Self {
        Self::new()
    }
}

/// Test data generator
pub struct TestDataGenerator;

impl TestDataGenerator {
    /// Generate random string
    pub fn random_string(length: usize) -> String {
        use fastrand;
        (0..length).map(|_| fastrand::alphanumeric()).collect()
    }

    /// Generate random email
    pub fn random_email() -> String {
        format!("test{}@example.com", Uuid::new_v4())
    }

    /// Generate random UUID
    pub fn random_uuid() -> String {
        Uuid::new_v4().to_string()
    }
}
