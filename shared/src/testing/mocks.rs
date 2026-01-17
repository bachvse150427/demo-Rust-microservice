//! Test mocks
//!
//! gRPC mocks, database mocks, cache mocks.
//!
//! Note: Mock implementations should be created in test modules using mockall.

/// Mock database trait
pub trait Database {
    fn query(&self, sql: &str) -> Result<Vec<String>, String>;
}

/// Mock cache trait
pub trait Cache {
    fn get(&self, key: &str) -> Result<Option<String>, String>;
    fn set(&self, key: &str, value: &str) -> Result<(), String>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use mockall::mock;

    mock! {
        pub Database {}
        impl Database for Database {
            fn query(&self, sql: &str) -> Result<Vec<String>, String>;
        }
    }

    mock! {
        pub Cache {}
        impl Cache for Cache {
            fn get(&self, key: &str) -> Result<Option<String>, String>;
            fn set(&self, key: &str, value: &str) -> Result<(), String>;
        }
    }
}
