//! Tracing setup
//!
//! OpenTelemetry distributed tracing configuration.

use opentelemetry::global;
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::trace::SdkTracerProvider;
use opentelemetry_sdk::Resource;
use std::time::Duration;
use thiserror::Error;
use tracing::info;

/// Tracing setup errors
#[derive(Debug, Error)]
pub enum TracingError {
    #[error("OpenTelemetry setup error: {0}")]
    SetupError(String),
}

impl From<opentelemetry_sdk::error::OTelSdkError> for TracingError {
    fn from(err: opentelemetry_sdk::error::OTelSdkError) -> Self {
        TracingError::SetupError(err.to_string())
    }
}

/// Setup OpenTelemetry tracing với basic configuration
pub fn setup_tracing(service_name: &str) -> Result<(), TracingError> {
    info!(service = %service_name, "Setting up OpenTelemetry tracing");

    // Create resource with service name using builder
    let resource = Resource::builder()
        .with_attributes(vec![opentelemetry::KeyValue::new(
            "service.name",
            service_name.to_string(),
        )])
        .build();

    // Create tracer provider builder with resource
    let provider = SdkTracerProvider::builder().with_resource(resource).build();

    // Set global tracer provider
    global::set_tracer_provider(provider);

    info!(service = %service_name, "OpenTelemetry tracing setup completed");
    Ok(())
}

/// Setup tracing với OTLP exporter
pub fn setup_tracing_with_otlp(service_name: &str, endpoint: &str) -> Result<(), TracingError> {
    info!(
        service = %service_name,
        endpoint = %endpoint,
        "Setting up OpenTelemetry tracing with OTLP exporter"
    );

    // Create resource with service name
    let resource = Resource::builder()
        .with_attributes(vec![opentelemetry::KeyValue::new(
            "service.name",
            service_name.to_string(),
        )])
        .build();

    // Build OTLP span exporter with Tonic (gRPC)
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .with_timeout(Duration::from_secs(10))
        .build()
        .map_err(|e| TracingError::SetupError(format!("Failed to create OTLP exporter: {}", e)))?;

    // Create tracer provider with OTLP exporter
    let provider = SdkTracerProvider::builder()
        .with_resource(resource)
        .with_batch_exporter(exporter)
        .build();

    // Set global tracer provider
    global::set_tracer_provider(provider);

    info!(
        service = %service_name,
        endpoint = %endpoint,
        "OpenTelemetry tracing with OTLP exporter setup completed"
    );
    Ok(())
}

/// Setup tracing với OTLP exporter và custom configuration
pub fn setup_tracing_with_otlp_config(
    service_name: &str,
    endpoint: &str,
    timeout: Duration,
) -> Result<(), TracingError> {
    info!(
        service = %service_name,
        endpoint = %endpoint,
        timeout_secs = %timeout.as_secs(),
        "Setting up OpenTelemetry tracing with OTLP exporter and custom config"
    );

    // Create resource with service name
    let resource = Resource::builder()
        .with_attributes(vec![opentelemetry::KeyValue::new(
            "service.name",
            service_name.to_string(),
        )])
        .build();

    // Build OTLP span exporter with Tonic (gRPC) and custom timeout
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .with_timeout(timeout)
        .build()
        .map_err(|e| TracingError::SetupError(format!("Failed to create OTLP exporter: {}", e)))?;

    // Create tracer provider with OTLP exporter
    let provider = SdkTracerProvider::builder()
        .with_resource(resource)
        .with_batch_exporter(exporter)
        .build();

    // Set global tracer provider
    global::set_tracer_provider(provider);

    info!(
        service = %service_name,
        endpoint = %endpoint,
        "OpenTelemetry tracing with OTLP exporter setup completed"
    );
    Ok(())
}
