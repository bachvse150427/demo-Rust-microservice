//! ClickHouse connection
//!
//! Provides ClickHouse connection với retry logic.
//!
//! Performance Notes:
//! - `clickhouse::Client` has internal connection pooling
//! - Client automatically manages connection lifecycle
//! - Single Client instance can handle multiple concurrent queries
//! - No need for manual connection pooling - Client handles it internally

use clickhouse::Client;
use std::time::Duration;
use tokio::time::sleep;

/// ClickHouse connection pool
///
/// Note: `clickhouse::Client` has built-in connection pooling.
/// This wrapper provides retry logic and health checks.
/// The underlying Client automatically manages connections.
pub struct ClickHousePool {
    client: Client,
}

impl ClickHousePool {
    /// Create new ClickHouse connection với retry logic
    pub async fn new(url: &str) -> Result<Self, clickhouse::error::Error> {
        let mut retries = 5;
        let mut delay = Duration::from_secs(1);

        loop {
            let client = Client::default().with_url(url);
            // Test connection
            match client.query("SELECT 1").fetch_all::<u8>().await {
                Ok(_) => return Ok(ClickHousePool { client }),
                Err(e) => {
                    if retries == 0 {
                        return Err(e);
                    }
                }
            }

            retries -= 1;
            sleep(delay).await;
            delay *= 2; // Exponential backoff
        }
    }

    /// Get client reference
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Health check
    pub async fn health_check(&self) -> Result<(), clickhouse::error::Error> {
        self.client.query("SELECT 1").fetch_all::<u8>().await?;
        Ok(())
    }
}
