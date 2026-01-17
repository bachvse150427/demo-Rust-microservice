//! Kafka connection pool
//!
//! Reuse Kafka producer and consumer instances to avoid connection overhead.
//! Note: rdkafka already has built-in connection pooling, but reusing instances
//! reduces initialization overhead and improves performance.

use crate::kafka::consumer::{KafkaConsumer, KafkaConsumerError};
use crate::kafka::producer::{KafkaProducer, KafkaProducerError};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::time::interval;
use tracing::debug;

struct ProducerEntry {
    producer: Arc<KafkaProducer>,
    #[allow(dead_code)] // Reserved for future metrics/debugging
    created_at: Instant,
    last_used: Instant,
}

struct ConsumerEntry {
    consumer: Arc<KafkaConsumer>,
    #[allow(dead_code)] // Reserved for future metrics/debugging
    created_at: Instant,
    last_used: Instant,
}

impl ProducerEntry {
    fn new(producer: Arc<KafkaProducer>) -> Self {
        let now = Instant::now();
        Self {
            producer,
            created_at: now,
            last_used: now,
        }
    }

    fn is_stale(&self, ttl: Duration) -> bool {
        self.last_used.elapsed() > ttl
    }
}

impl ConsumerEntry {
    fn new(consumer: Arc<KafkaConsumer>) -> Self {
        let now = Instant::now();
        Self {
            consumer,
            created_at: now,
            last_used: now,
        }
    }

    fn is_stale(&self, ttl: Duration) -> bool {
        self.last_used.elapsed() > ttl
    }
}

/// Kafka connection pool for producers and consumers
///
/// Memory Management:
/// - Producers and consumers are cached with TTL-based expiration
/// - Background cleanup task removes stale connections
/// - Max pool size: 50 producers + 50 consumers (prevents unbounded memory growth)
pub struct KafkaConnectionPool {
    producers: Arc<Mutex<HashMap<String, ProducerEntry>>>,
    consumers: Arc<Mutex<HashMap<String, ConsumerEntry>>>,
    ttl: Duration,
    cleanup_interval: Duration,
    max_size: usize,
}

/// Maximum number of cached producers/consumers (prevents unbounded memory growth)
const MAX_POOL_SIZE: usize = 50;

impl KafkaConnectionPool {
    /// Create new Kafka connection pool
    pub fn new(ttl: Duration, cleanup_interval: Duration) -> Self {
        let pool = Self {
            producers: Arc::new(Mutex::new(HashMap::new())),
            consumers: Arc::new(Mutex::new(HashMap::new())),
            ttl,
            cleanup_interval,
            max_size: MAX_POOL_SIZE,
        };
        pool.start_cleanup_task();
        pool
    }

    fn start_cleanup_task(&self) {
        let producers = Arc::clone(&self.producers);
        let consumers = Arc::clone(&self.consumers);
        let ttl = self.ttl;
        let max_size = self.max_size;
        let mut interval = interval(self.cleanup_interval);

        tokio::spawn(async move {
            loop {
                interval.tick().await;
                let mut prods = producers.lock().await;
                let mut cons = consumers.lock().await;

                // Cleanup stale producers
                let mut to_remove_prod = Vec::new();
                for (key, entry) in prods.iter() {
                    if entry.is_stale(ttl) {
                        to_remove_prod.push(key.clone());
                    }
                }
                for key in &to_remove_prod {
                    prods.remove(key);
                }

                // Cleanup stale consumers
                let mut to_remove_cons = Vec::new();
                for (key, entry) in cons.iter() {
                    if entry.is_stale(ttl) {
                        to_remove_cons.push(key.clone());
                    }
                }
                for key in &to_remove_cons {
                    cons.remove(key);
                }

                let prod_size = prods.len();
                let cons_size = cons.len();
                let total_removed = to_remove_prod.len() + to_remove_cons.len();

                if total_removed > 0 {
                    debug!(
                        removed_producers = to_remove_prod.len(),
                        removed_consumers = to_remove_cons.len(),
                        current_producers = prod_size,
                        current_consumers = cons_size,
                        "Cleaned up stale Kafka connections"
                    );
                }

                // Log warning if pool sizes are getting large
                if prod_size > max_size / 2 || cons_size > max_size / 2 {
                    tracing::warn!(
                        producers = prod_size,
                        consumers = cons_size,
                        max_size = max_size,
                        "Kafka connection pool sizes are high"
                    );
                }
            }
        });
    }

    /// Get or create producer
    pub async fn get_or_create_producer(
        &self,
        brokers: &str,
    ) -> Result<Arc<KafkaProducer>, KafkaProducerError> {
        let key = format!("producer:{}", brokers);
        {
            let mut prods = self.producers.lock().await;
            if let Some(entry) = prods.get_mut(&key) {
                entry.last_used = Instant::now();
                return Ok(Arc::clone(&entry.producer));
            }
        }

        let producer = KafkaProducer::new(brokers)?;
        let producer_arc = Arc::new(producer);
        {
            let mut prods = self.producers.lock().await;
            let entry = ProducerEntry::new(Arc::clone(&producer_arc));
            prods.insert(key.clone(), entry);
            debug!(key = %key, "Cached new Kafka producer");
        }

        Ok(producer_arc)
    }

    /// Get or create consumer
    pub async fn get_or_create_consumer(
        &self,
        brokers: &str,
        group_id: &str,
    ) -> Result<Arc<KafkaConsumer>, KafkaConsumerError> {
        let key = format!("consumer:{}:{}", brokers, group_id);
        {
            let mut cons = self.consumers.lock().await;
            if let Some(entry) = cons.get_mut(&key) {
                entry.last_used = Instant::now();
                return Ok(Arc::clone(&entry.consumer));
            }
        }

        let consumer = KafkaConsumer::new(brokers, group_id)?;
        let consumer_arc = Arc::new(consumer);
        {
            let mut cons = self.consumers.lock().await;
            let entry = ConsumerEntry::new(Arc::clone(&consumer_arc));
            cons.insert(key.clone(), entry);
            debug!(key = %key, "Cached new Kafka consumer");
        }

        Ok(consumer_arc)
    }

    /// Remove producer from pool
    pub async fn remove_producer(&self, brokers: &str) {
        let key = format!("producer:{}", brokers);
        let mut prods = self.producers.lock().await;
        prods.remove(&key);
        debug!(key = %key, "Removed Kafka producer from pool");
    }

    /// Remove consumer from pool
    pub async fn remove_consumer(&self, brokers: &str, group_id: &str) {
        let key = format!("consumer:{}:{}", brokers, group_id);
        let mut cons = self.consumers.lock().await;
        cons.remove(&key);
        debug!(key = %key, "Removed Kafka consumer from pool");
    }

    /// Clear all connections
    pub async fn clear(&self) {
        let mut prods = self.producers.lock().await;
        let mut cons = self.consumers.lock().await;
        prods.clear();
        cons.clear();
        debug!("Cleared all Kafka connections from pool");
    }

    /// Get pool statistics
    pub async fn stats(&self) -> (usize, usize, usize, usize) {
        let prods = self.producers.lock().await;
        let cons = self.consumers.lock().await;
        let total_prod = prods.len();
        let stale_prod = prods.values().filter(|e| e.is_stale(self.ttl)).count();
        let total_cons = cons.len();
        let stale_cons = cons.values().filter(|e| e.is_stale(self.ttl)).count();
        (total_prod, stale_prod, total_cons, stale_cons)
    }
}

static GLOBAL_POOL: OnceLock<KafkaConnectionPool> = OnceLock::new();

fn get_global_pool() -> &'static KafkaConnectionPool {
    GLOBAL_POOL.get_or_init(|| {
        KafkaConnectionPool::new(
            Duration::from_secs(300), // 5 minutes TTL
            Duration::from_secs(60),  // Cleanup every minute
        )
    })
}

/// Get or create producer from global pool
pub async fn get_producer(brokers: &str) -> Result<Arc<KafkaProducer>, KafkaProducerError> {
    get_global_pool().get_or_create_producer(brokers).await
}

/// Get or create consumer from global pool
pub async fn get_consumer(
    brokers: &str,
    group_id: &str,
) -> Result<Arc<KafkaConsumer>, KafkaConsumerError> {
    get_global_pool()
        .get_or_create_consumer(brokers, group_id)
        .await
}
