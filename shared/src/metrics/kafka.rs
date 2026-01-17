//! Kafka metrics
//!
//! Producer/consumer metrics, connection metrics, topic metrics với Prometheus.

use prometheus::{
    Counter, Gauge, Histogram, HistogramOpts, IntCounter, IntCounterVec, IntGauge, Opts, Registry,
};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, trace};

/// Kafka metrics
pub struct KafkaMetrics {
    // Producer metrics
    messages_produced_total: IntCounterVec,
    messages_produced_bytes: Counter,
    producer_errors_total: IntCounterVec,
    producer_latency: Histogram,
    producer_batch_size: Histogram,

    // Consumer metrics
    messages_consumed_total: IntCounterVec,
    messages_consumed_bytes: Counter,
    consumer_errors_total: IntCounterVec,
    consumer_lag: IntGauge,
    consumer_latency: Histogram,
    consumer_offset: IntGauge,

    // Connection metrics
    connection_status: IntGauge,
    connection_errors_total: IntCounter,
    reconnections_total: IntCounter,

    // Topic metrics
    topic_partitions: IntGauge,
    topic_replication_factor: IntGauge,
    topic_size: Gauge,

    // Registry
    registry: Arc<Registry>,
}

impl KafkaMetrics {
    /// Create new Kafka metrics
    pub fn new(service_name: &str) -> Result<Self, prometheus::Error> {
        let registry = Registry::new();

        // Producer metrics
        let messages_produced_total = IntCounterVec::new(
            Opts::new(
                "kafka_messages_produced_total",
                "Total number of messages produced to Kafka",
            )
            .const_label("service", service_name),
            &["topic"],
        )?;

        let messages_produced_bytes = Counter::with_opts(
            Opts::new(
                "kafka_messages_produced_bytes_total",
                "Total bytes of messages produced to Kafka",
            )
            .const_label("service", service_name),
        )?;

        let producer_errors_total = IntCounterVec::new(
            Opts::new(
                "kafka_producer_errors_total",
                "Total number of producer errors",
            )
            .const_label("service", service_name),
            &["topic", "error_type"],
        )?;

        let producer_latency = Histogram::with_opts(
            HistogramOpts::new(
                "kafka_producer_latency_seconds",
                "Producer message latency in seconds",
            )
            .const_label("service", service_name)
            .buckets(vec![
                0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
            ]),
        )?;

        let producer_batch_size = Histogram::with_opts(
            HistogramOpts::new("kafka_producer_batch_size", "Producer batch size")
                .const_label("service", service_name)
                .buckets(vec![
                    1.0, 2.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0,
                ]),
        )?;

        // Consumer metrics
        let messages_consumed_total = IntCounterVec::new(
            Opts::new(
                "kafka_messages_consumed_total",
                "Total number of messages consumed from Kafka",
            )
            .const_label("service", service_name),
            &["topic"],
        )?;

        let messages_consumed_bytes = Counter::with_opts(
            Opts::new(
                "kafka_messages_consumed_bytes_total",
                "Total bytes of messages consumed from Kafka",
            )
            .const_label("service", service_name),
        )?;

        let consumer_errors_total = IntCounterVec::new(
            Opts::new(
                "kafka_consumer_errors_total",
                "Total number of consumer errors",
            )
            .const_label("service", service_name),
            &["topic", "error_type"],
        )?;

        let consumer_lag = IntGauge::new("kafka_consumer_lag", "Consumer lag in messages")?;

        let consumer_latency = Histogram::with_opts(
            HistogramOpts::new(
                "kafka_consumer_latency_seconds",
                "Consumer message processing latency in seconds",
            )
            .const_label("service", service_name)
            .buckets(vec![
                0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
            ]),
        )?;

        let consumer_offset = IntGauge::new("kafka_consumer_offset", "Current consumer offset")?;

        // Connection metrics
        let connection_status = IntGauge::new(
            "kafka_connection_status",
            "Kafka connection status (1=connected, 0=disconnected)",
        )?;

        let connection_errors_total = IntCounter::new(
            "kafka_connection_errors_total",
            "Total number of connection errors",
        )?;

        let reconnections_total =
            IntCounter::new("kafka_reconnections_total", "Total number of reconnections")?;

        // Topic metrics
        let topic_partitions =
            IntGauge::new("kafka_topic_partitions", "Number of partitions in topic")?;

        let topic_replication_factor = IntGauge::new(
            "kafka_topic_replication_factor",
            "Replication factor of topic",
        )?;

        let topic_size = Gauge::new("kafka_topic_size_bytes", "Size of topic in bytes")?;

        // Register metrics
        registry.register(Box::new(messages_produced_total.clone()))?;
        registry.register(Box::new(messages_produced_bytes.clone()))?;
        registry.register(Box::new(producer_errors_total.clone()))?;
        registry.register(Box::new(producer_latency.clone()))?;
        registry.register(Box::new(producer_batch_size.clone()))?;
        registry.register(Box::new(messages_consumed_total.clone()))?;
        registry.register(Box::new(messages_consumed_bytes.clone()))?;
        registry.register(Box::new(consumer_errors_total.clone()))?;
        registry.register(Box::new(consumer_lag.clone()))?;
        registry.register(Box::new(consumer_latency.clone()))?;
        registry.register(Box::new(consumer_offset.clone()))?;
        registry.register(Box::new(connection_status.clone()))?;
        registry.register(Box::new(connection_errors_total.clone()))?;
        registry.register(Box::new(reconnections_total.clone()))?;
        registry.register(Box::new(topic_partitions.clone()))?;
        registry.register(Box::new(topic_replication_factor.clone()))?;
        registry.register(Box::new(topic_size.clone()))?;

        Ok(Self {
            messages_produced_total,
            messages_produced_bytes,
            producer_errors_total,
            producer_latency,
            producer_batch_size,
            messages_consumed_total,
            messages_consumed_bytes,
            consumer_errors_total,
            consumer_lag,
            consumer_latency,
            consumer_offset,
            connection_status,
            connection_errors_total,
            reconnections_total,
            topic_partitions,
            topic_replication_factor,
            topic_size,
            registry: Arc::new(registry),
        })
    }

    /// Record message produced
    pub fn record_message_produced(&self, topic: &str, size: usize, latency: Duration) {
        self.messages_produced_total
            .with_label_values(&[topic])
            .inc();
        self.messages_produced_bytes.inc_by(size as f64);
        self.producer_latency.observe(latency.as_secs_f64());

        trace!(
            topic = %topic,
            size = size,
            latency_ms = latency.as_millis(),
            "Kafka message produced"
        );
    }

    /// Record message produced batch
    pub fn record_message_produced_batch(
        &self,
        topic: &str,
        batch_size: usize,
        total_size: usize,
        latency: Duration,
    ) {
        self.messages_produced_total
            .with_label_values(&[topic])
            .inc_by(batch_size as u64);
        self.messages_produced_bytes.inc_by(total_size as f64);
        self.producer_latency.observe(latency.as_secs_f64());
        self.producer_batch_size.observe(batch_size as f64);
    }

    /// Record producer error
    pub fn record_producer_error(&self, topic: &str, error_type: &str) {
        self.producer_errors_total
            .with_label_values(&[topic, error_type])
            .inc();

        debug!(topic = %topic, error_type = %error_type, "Kafka producer error");
    }

    /// Record message consumed
    pub fn record_message_consumed(&self, topic: &str, size: usize, latency: Duration) {
        self.messages_consumed_total
            .with_label_values(&[topic])
            .inc();
        self.messages_consumed_bytes.inc_by(size as f64);
        self.consumer_latency.observe(latency.as_secs_f64());
    }

    /// Record consumer error
    pub fn record_consumer_error(&self, topic: &str, error_type: &str) {
        self.consumer_errors_total
            .with_label_values(&[topic, error_type])
            .inc();
    }

    /// Set consumer lag
    pub fn set_consumer_lag(&self, lag: i64) {
        self.consumer_lag.set(lag);
    }

    /// Set consumer offset
    pub fn set_consumer_offset(&self, offset: i64) {
        self.consumer_offset.set(offset);
    }

    /// Set connection status
    pub fn set_connection_status(&self, connected: bool) {
        self.connection_status.set(if connected { 1 } else { 0 });
    }

    /// Record connection error
    pub fn record_connection_error(&self) {
        self.connection_errors_total.inc();
        self.connection_status.set(0);
    }

    /// Record reconnection
    pub fn record_reconnection(&self) {
        self.reconnections_total.inc();
        self.connection_status.set(1);
    }

    /// Set topic partitions
    pub fn set_topic_partitions(&self, partitions: i64) {
        self.topic_partitions.set(partitions);
    }

    /// Set topic replication factor
    pub fn set_topic_replication_factor(&self, replication_factor: i64) {
        self.topic_replication_factor.set(replication_factor);
    }

    /// Set topic size
    pub fn set_topic_size(&self, size: f64) {
        self.topic_size.set(size);
    }

    /// Get registry
    pub fn registry(&self) -> &Registry {
        &self.registry
    }
}
