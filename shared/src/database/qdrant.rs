//! Qdrant connection
//!
//! Provides Qdrant vector database connection.

use qdrant_client::Qdrant;
use std::time::Duration;
use tokio::time::sleep;

/// Qdrant connection pool
pub struct QdrantPool {
    client: Qdrant,
}

impl QdrantPool {
    /// Create new Qdrant connection với retry logic
    pub async fn new(url: &str) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let mut retries = 5;
        let mut delay = Duration::from_secs(1);

        loop {
            match Qdrant::from_url(url).build() {
                Ok(client) => {
                    // Test connection
                    match client.health_check().await {
                        Ok(_) => return Ok(QdrantPool { client }),
                        Err(e) => {
                            if retries == 0 {
                                return Err(Box::new(std::io::Error::other(format!(
                                    "Qdrant health check failed: {}",
                                    e
                                ))));
                            }
                        }
                    }
                }
                Err(e) => {
                    if retries == 0 {
                        return Err(Box::new(std::io::Error::other(format!(
                            "Qdrant connection failed: {}",
                            e
                        ))));
                    }
                }
            }

            retries -= 1;
            sleep(delay).await;
            delay *= 2; // Exponential backoff
        }
    }

    /// Get client reference
    pub fn client(&self) -> &Qdrant {
        &self.client
    }

    /// Health check
    pub async fn health_check(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.client.health_check().await.map_err(
            |e| -> Box<dyn std::error::Error + Send + Sync> {
                Box::new(std::io::Error::other(format!("Qdrant error: {}", e)))
            },
        )?;
        Ok(())
    }
}
