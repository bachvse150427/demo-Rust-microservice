//! Metrics registry
//!
//! Prometheus metrics setup.

use prometheus::{Counter, CounterVec, Histogram, HistogramOpts, Opts, Registry};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Metrics registry
pub struct MetricsRegistry {
    registry: Registry,
    #[allow(dead_code)]
    request_counter: Counter,
    #[allow(dead_code)]
    request_duration: Histogram,
    // Dynamic histograms for method duration tracking
    method_duration: Arc<Mutex<HashMap<String, Histogram>>>,
    // Dynamic counters for method call tracking
    method_counter: Arc<Mutex<HashMap<String, CounterVec>>>,
}

impl MetricsRegistry {
    /// Create new metrics registry
    pub fn new() -> Result<Self, prometheus::Error> {
        let registry = Registry::new();

        let request_counter =
            Counter::with_opts(Opts::new("http_requests_total", "Total HTTP requests"))?;

        let request_duration = Histogram::with_opts(
            HistogramOpts::new("http_request_duration_seconds", "HTTP request duration").buckets(
                vec![
                    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
                ],
            ),
        )?;

        registry.register(Box::new(request_counter.clone()))?;
        registry.register(Box::new(request_duration.clone()))?;

        Ok(MetricsRegistry {
            registry,
            request_counter,
            request_duration,
            method_duration: Arc::new(Mutex::new(HashMap::new())),
            method_counter: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Get registry reference
    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// Record duration for a method/operation
    ///
    /// Records the duration of an operation in seconds.
    /// Creates a histogram metric if it doesn't exist.
    ///
    /// # Arguments
    /// * `method_name` - Name of the method/operation (e.g., "schema_registry.get_schema")
    /// * `duration` - Duration of the operation
    pub fn record_duration(&self, method_name: &str, duration: Duration) {
        let duration_seconds = duration.as_secs_f64();

        // Get or create histogram for this method
        let mut histograms = self.method_duration.lock().unwrap();
        let histogram = histograms
            .entry(method_name.to_string())
            .or_insert_with(|| {
                // Create new histogram for this method
                let histogram = Histogram::with_opts(
                    HistogramOpts::new(
                        format!("method_duration_seconds_{}", method_name.replace(".", "_")),
                        format!("Duration of {} in seconds", method_name),
                    )
                    .buckets(vec![
                        0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
                    ]),
                )
                .unwrap();

                // Register with registry
                self.registry.register(Box::new(histogram.clone())).unwrap();
                histogram
            });

        histogram.observe(duration_seconds);
    }

    /// Increment counter for a method/operation
    ///
    /// Increments a counter metric for tracking method calls.
    /// Creates a counter metric if it doesn't exist.
    ///
    /// # Arguments
    /// * `counter_name` - Name of the counter (e.g., "schema_registry_queries_total")
    /// * `labels` - Optional labels as key-value pairs (e.g., [("status", "success")])
    pub fn increment_counter(&self, counter_name: &str, labels: &[(&str, &str)]) {
        // Get or create counter for this name
        let mut counters = self.method_counter.lock().unwrap();

        // Create counter key from name and labels
        let label_keys: Vec<&str> = labels.iter().map(|(k, _)| *k).collect();
        let counter_key = format!("{}:{}", counter_name, label_keys.join(","));

        let counter_vec = counters.entry(counter_key.clone()).or_insert_with(|| {
            // Create new counter vector for this counter name
            let counter_vec = CounterVec::new(
                Opts::new(
                    format!("{}_total", counter_name.replace(".", "_")),
                    format!("Total number of {}", counter_name),
                ),
                &label_keys,
            )
            .unwrap();

            // Register with registry
            self.registry
                .register(Box::new(counter_vec.clone()))
                .unwrap();
            counter_vec
        });

        // Get label values
        let label_values: Vec<&str> = labels.iter().map(|(_, v)| *v).collect();
        counter_vec.with_label_values(&label_values).inc();
    }
}
