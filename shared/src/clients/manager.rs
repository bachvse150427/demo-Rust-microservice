//! gRPC client manager
//!
//! Manages multiple gRPC client connections for service-to-service communication.

use crate::clients::grpc::{BlockchainClient, GrpcClientError, ServiceClient};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

/// gRPC client manager
pub struct GrpcClientManager {
    clients: Arc<RwLock<HashMap<String, Arc<ServiceClient>>>>,
    blockchain_client: Arc<RwLock<Option<Arc<BlockchainClient>>>>,
}

impl GrpcClientManager {
    /// Create new gRPC client manager
    pub fn new() -> Self {
        GrpcClientManager {
            clients: Arc::new(RwLock::new(HashMap::new())),
            blockchain_client: Arc::new(RwLock::new(None)),
        }
    }

    /// Get or create client for service
    pub async fn get_client(
        &self,
        service_name: &str,
        service_address: &str,
    ) -> Result<Arc<ServiceClient>, GrpcClientError> {
        let mut clients = self.clients.write().await;

        if let Some(client) = clients.get(service_name) {
            return Ok(client.clone());
        }

        // Create new client
        let client = Arc::new(ServiceClient::new(service_address, service_name).await?);
        clients.insert(service_name.to_string(), client.clone());
        Ok(client)
    }

    /// Get blockchain client
    pub async fn get_blockchain_client(
        &self,
        blockchain_address: &str,
    ) -> Result<Arc<BlockchainClient>, GrpcClientError> {
        let mut blockchain = self.blockchain_client.write().await;

        if let Some(client) = blockchain.as_ref() {
            return Ok(client.clone());
        }

        // Create new blockchain client
        let client = Arc::new(BlockchainClient::new(blockchain_address).await?);
        *blockchain = Some(client.clone());
        Ok(client)
    }

    /// Remove client
    pub async fn remove_client(&self, service_name: &str) {
        let mut clients = self.clients.write().await;
        clients.remove(service_name);
    }

    /// List all connected services
    pub async fn list_services(&self) -> Vec<String> {
        let clients = self.clients.read().await;
        clients.keys().cloned().collect()
    }
}

impl Default for GrpcClientManager {
    fn default() -> Self {
        Self::new()
    }
}
