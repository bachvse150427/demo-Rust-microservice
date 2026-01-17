//! Service Communication Business Service
//!
//! Business logic for inter-service messaging operations.
//!
//! # UUID v7 Optimization
//! - All UUID fields use binary format (Vec<u8>, 16 bytes)
//! - Kafka headers accept bytes directly via correlation_id.as_slice()
//! - For tracing spans, use format!("{:?}", correlation_id) for display

// External crates
use chrono::Utc;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tracing::{debug, error, info, instrument, warn, Span};

// Crate modules
use crate::application::{
    models::service_communication::models::{
        message_priority, message_status, BatchMessageResult, BroadcastMessageData,
        BroadcastMessageRequest, GetMessageStatusData, GetMessageStatusRequest, MessageRecord,
        RequestReplyData, RequestReplyRequest, SendBatchMessagesData, SendBatchMessagesRequest,
        SendMessageData, SendMessageRequest, ServiceMessage, SubscribeToServiceRequest,
    },
    repository::service_communication::ServiceCommunicationRepository,
};
use crate::infrastructure::{
    dt_to_ts, ensure_correlation_id, generate_uuid_v7_bytes, generate_uuid_v7_string,
    service_communication_error, uuid_bytes_to_string, KafkaProducer, MetricsRegistry, Result,
};

/// Service Communication Business Service
#[derive(Clone)]
pub struct ServiceCommunicationService {
    repository: Arc<ServiceCommunicationRepository>,
    producer: Arc<KafkaProducer>,
    metrics: Arc<MetricsRegistry>,
    service_name: String,
    brokers: String,
}

impl ServiceCommunicationService {
    /// Create a new service
    pub fn new(
        repository: Arc<ServiceCommunicationRepository>,
        producer: Arc<KafkaProducer>,
        metrics: Arc<MetricsRegistry>,
        service_name: String,
        brokers: String,
    ) -> Self {
        Self {
            repository,
            producer,
            metrics,
            service_name,
            brokers,
        }
    }

    /// Send a message to a target service
    #[instrument(skip(self, request), fields(correlation_id, target_service = %request.target_service))]
    pub async fn send_message(&self, request: SendMessageRequest) -> Result<SendMessageData> {
        let start = Instant::now();

        // Validate request
        request.validate()?;

        // Generate message ID and correlation ID
        let message_id = generate_uuid_v7_bytes();
        let correlation_id = ensure_correlation_id(&request.correlation_id);

        // Record correlation ID in span (convert to string for tracing display)
        Span::current().record("correlation_id", uuid_bytes_to_string(&correlation_id));

        let source_service = if request.source_service.is_empty() {
            self.service_name.clone()
        } else {
            request.source_service.clone()
        };

        // Convert DateTime to proto Timestamp
        let now_timestamp = dt_to_ts(Utc::now());

        // Create message record
        let record = MessageRecord {
            message_id: message_id.clone(),
            source_service: source_service.clone(),
            target_service: request.target_service.clone(),
            message_type: request.message_type.clone(),
            payload: request.payload.clone(),
            headers: request.headers.clone(),
            correlation_id: correlation_id.clone(),
            priority: request.priority,
            ttl_ms: request.ttl_ms,
            require_ack: request.require_ack,
            status: message_status::PENDING,
            retry_count: 0,
            created_at: Some(now_timestamp),
            sent_at: None,
            delivered_at: None,
            error_message: String::new(),
        };

        // Store message in ScyllaDB
        self.repository.store_message(&record).await?;

        // Build topic name based on target service
        let topic = format!(
            "service-{}",
            request.target_service.to_lowercase().replace("-", "_")
        );

        // Build headers as Vec for KafkaProducer API (direct bytes, no allocation overhead)
        let headers_vec: Vec<(&str, &[u8])> = vec![
            ("correlation_id", correlation_id.as_slice()),
            ("message_type", request.message_type.as_bytes()),
            ("source_service", source_service.as_bytes()),
        ];

        // Convert message_id to string for Kafka key (Kafka keys are often strings)
        let message_id_str = uuid_bytes_to_string(&message_id);

        // Send to Kafka using KafkaProducer wrapper
        match self
            .producer
            .publish_with_headers_and_metadata(
                &topic,
                Some(&message_id_str),
                &request.payload,
                headers_vec,
            )
            .await
        {
            Ok(metadata) => {
                debug!(
                    "Message sent to Kafka: topic={}, partition={}, offset={}",
                    topic, metadata.partition, metadata.offset
                );

                // Update message status to sent
                self.repository
                    .update_message_status(&message_id, message_status::SENT, 0, None)
                    .await?;

                // Record metrics
                self.metrics
                    .record_duration("service_communication.send_message", start.elapsed());
                self.metrics.increment_counter(
                    "messages_sent",
                    &[
                        ("target_service", &request.target_service),
                        ("status", "success"),
                        ("priority", &request.priority.to_string()),
                    ],
                );

                info!(
                    correlation_id = ?correlation_id,
                    message_id = ?message_id,
                    "✓ Message sent successfully"
                );

                // Convert timestamp to proto Timestamp
                let sent_at_timestamp = dt_to_ts(Utc::now());

                Ok(SendMessageData {
                    message_id,
                    status: message_status::SENT,
                    sent_at: Some(sent_at_timestamp),
                })
            }
            Err(err) => {
                error!("Failed to send message to Kafka: {}", err);

                // Update message status to failed
                self.repository
                    .update_message_status(
                        &message_id,
                        message_status::FAILED,
                        0,
                        Some(err.to_string()),
                    )
                    .await?;

                // Record metrics
                self.metrics.increment_counter(
                    "messages_sent",
                    &[
                        ("target_service", &request.target_service),
                        ("status", "failed"),
                        ("priority", &request.priority.to_string()),
                    ],
                );

                error!(
                    correlation_id = ?correlation_id,
                    target_service = %request.target_service,
                    error = %err,
                    "Failed to send message"
                );

                Err(service_communication_error(
                    &request.target_service,
                    &correlation_id,
                    err,
                ))
            }
        }
    }

    /// Send batch messages
    #[instrument(skip(self, request), fields(correlation_id, batch_size = request.messages.len()))]
    pub async fn send_batch_messages(
        &self,
        request: SendBatchMessagesRequest,
    ) -> Result<SendBatchMessagesData> {
        let start = Instant::now();

        // Validate request
        request.validate()?;

        let correlation_id = ensure_correlation_id(&request.correlation_id);
        Span::current().record("correlation_id", uuid_bytes_to_string(&correlation_id));

        let mut results = Vec::with_capacity(request.messages.len());
        let mut sent_count = 0;
        let mut failed_count = 0;

        if request.ordered {
            // Send messages sequentially to preserve order
            for msg in request.messages {
                let mut msg = msg;
                msg.correlation_id = correlation_id.clone();
                if msg.source_service.is_empty() {
                    msg.source_service = request.source_service.clone();
                }

                match self.send_message(msg).await {
                    Ok(response) => {
                        results.push(BatchMessageResult {
                            message_id: response.message_id,
                            success: true,
                            status: response.status,
                            error_message: String::new(),
                        });
                        sent_count += 1;
                    }
                    Err(e) => {
                        results.push(BatchMessageResult {
                            message_id: Vec::new(),
                            success: false,
                            status: message_status::FAILED,
                            error_message: e.to_string(),
                        });
                        failed_count += 1;
                    }
                }
            }
        } else {
            // Send messages in parallel
            let mut handles = Vec::with_capacity(request.messages.len());

            for msg in request.messages {
                let mut msg = msg;
                msg.correlation_id = correlation_id.clone();
                if msg.source_service.is_empty() {
                    msg.source_service = request.source_service.clone();
                }

                let service = self.clone();
                handles.push(tokio::spawn(async move { service.send_message(msg).await }));
            }

            for handle in handles {
                match handle.await {
                    Ok(Ok(response)) => {
                        results.push(BatchMessageResult {
                            message_id: response.message_id,
                            success: true,
                            status: response.status,
                            error_message: String::new(),
                        });
                        sent_count += 1;
                    }
                    Ok(Err(e)) => {
                        results.push(BatchMessageResult {
                            message_id: Vec::new(),
                            success: false,
                            status: message_status::FAILED,
                            error_message: e.to_string(),
                        });
                        failed_count += 1;
                    }
                    Err(e) => {
                        results.push(BatchMessageResult {
                            message_id: Vec::new(),
                            success: false,
                            status: message_status::FAILED,
                            error_message: format!("task panicked: {}", e),
                        });
                        failed_count += 1;
                    }
                }
            }
        }

        // Record metrics
        self.metrics
            .record_duration("service_communication.send_batch_messages", start.elapsed());
        self.metrics.increment_counter(
            "batch_messages_sent",
            &[
                (
                    "status",
                    if failed_count > 0 {
                        "partial"
                    } else {
                        "success"
                    },
                ),
                ("sent_count", &sent_count.to_string()),
                ("failed_count", &failed_count.to_string()),
            ],
        );

        info!(
            correlation_id = ?correlation_id,
            sent_count = sent_count,
            failed_count = failed_count,
            "✓ Batch messages processed"
        );

        // Convert timestamp to proto Timestamp
        let sent_at_timestamp = dt_to_ts(Utc::now());

        Ok(SendBatchMessagesData {
            batch_id: correlation_id,
            sent_count,
            failed_count,
            results,
            sent_at: Some(sent_at_timestamp),
        })
    }

    /// Request-Reply pattern
    #[instrument(skip(self, request), fields(correlation_id, target_service = %request.target_service))]
    pub async fn request_reply(&self, request: RequestReplyRequest) -> Result<RequestReplyData> {
        let start = Instant::now();

        // Validate request
        request.validate()?;

        let request_id = generate_uuid_v7_bytes();
        let correlation_id = ensure_correlation_id(&request.correlation_id);
        Span::current().record("correlation_id", uuid_bytes_to_string(&correlation_id));

        // Build request topic and reply topic
        let request_topic = format!(
            "service-{}-requests",
            request.target_service.to_lowercase().replace("-", "_")
        );
        let _reply_topic = format!(
            "service-{}-replies",
            self.service_name.to_lowercase().replace("-", "_")
        );

        // Build Kafka headers with reply-to (direct bytes, no allocation overhead)
        let source_service = if request.source_service.is_empty() {
            self.service_name.clone()
        } else {
            request.source_service.clone()
        };

        // Build headers as Vec for KafkaProducer API
        let headers_vec: Vec<(&str, &[u8])> = vec![
            ("correlation_id", correlation_id.as_slice()),
            ("request_id", request_id.as_slice()),
            ("request_type", request.request_type.as_bytes()),
            ("source_service", source_service.as_bytes()),
            ("reply_to", source_service.as_bytes()),
        ];

        // Convert request_id to string for Kafka key (Kafka keys are often strings)
        let request_id_str = uuid_bytes_to_string(&request_id);

        // Send request to Kafka using KafkaProducer wrapper
        match self
            .producer
            .publish_with_headers_and_metadata(
                &request_topic,
                Some(&request_id_str),
                &request.request_payload,
                headers_vec,
            )
            .await
        {
            Ok(metadata) => {
                debug!(
                    "Request sent to Kafka: topic={}, partition={}, offset={}",
                    request_topic, metadata.partition, metadata.offset
                );

                // Wait for reply with timeout using tokio::select!
                let reply_topic = format!(
                    "service-{}-replies",
                    self.service_name.to_lowercase().replace("-", "_")
                );
                let consumer_group = format!(
                    "{}-reply-{}",
                    self.service_name,
                    uuid_bytes_to_string(&request_id)
                );
                let timeout_duration = std::time::Duration::from_millis(request.timeout_ms as u64);

                // Create consumer for reply topic
                match crate::infrastructure::KafkaConsumer::new(&self.brokers, &consumer_group) {
                    Ok(consumer) => {
                        if let Err(e) = consumer.subscribe(&[&reply_topic]) {
                            warn!("Failed to subscribe to reply topic: {}", e);
                            // Fall back to returning success without waiting
                            let elapsed = start.elapsed();

                            // Convert timestamp to proto Timestamp
                            let responded_at_timestamp = dt_to_ts(Utc::now());

                            return Ok(RequestReplyData {
                                request_id,
                                response_payload: Vec::new(),
                                response_headers: HashMap::new(),
                                responded_at: Some(responded_at_timestamp),
                                latency_ms: elapsed.as_millis() as i64,
                            });
                        }

                        // ✅ CORRECT - Move consumer into task to avoid lifetime issues
                        use rdkafka::message::Headers;
                        use rdkafka::Message;

                        let correlation_id_clone = correlation_id.clone();

                        // Spawn consumer task (consumer moved into task)
                        let (tx, rx) = tokio::sync::oneshot::channel();
                        tokio::spawn(async move {
                            let stream_consumer = consumer.as_stream();
                            let deadline = tokio::time::Instant::now() + timeout_duration;
                            let poll_timeout = std::time::Duration::from_millis(100);

                            loop {
                                if tokio::time::Instant::now() >= deadline {
                                    let _ = tx.send(None);
                                    break;
                                }

                                match tokio::time::timeout(poll_timeout, stream_consumer.recv())
                                    .await
                                {
                                    Ok(Ok(msg)) => {
                                        // Check correlation_id
                                        if let Some(headers) = msg.headers() {
                                            let mut found_match = false;
                                            for i in 0..headers.count() {
                                                let header = headers.get(i);
                                                if header.key == "correlation_id"
                                                    && header.value
                                                        == Some(correlation_id_clone.as_slice())
                                                {
                                                    found_match = true;
                                                    break;
                                                }
                                            }

                                            if found_match {
                                                let response_payload =
                                                    msg.payload().unwrap_or(&[]).to_vec();
                                                let mut response_headers = HashMap::new();
                                                for j in 0..headers.count() {
                                                    let h = headers.get(j);
                                                    if let Some(v) = h.value {
                                                        response_headers.insert(
                                                            h.key.to_string(),
                                                            String::from_utf8_lossy(v).to_string(),
                                                        );
                                                    }
                                                }
                                                let _ = tx.send(Some((
                                                    response_payload,
                                                    response_headers,
                                                )));
                                                break;
                                            }
                                        }
                                    }
                                    Ok(Err(e)) => {
                                        debug!("Consumer error: {}", e);
                                    }
                                    Err(_) => {
                                        // Poll timeout, continue
                                    }
                                }
                            }
                        });

                        // Wait for result with timeout
                        let result = tokio::time::timeout(timeout_duration, rx).await;

                        match result {
                            Ok(Ok(Some((response_payload, response_headers)))) => {
                                // Record metrics
                                self.metrics.record_duration(
                                    "service_communication.request_reply",
                                    start.elapsed(),
                                );
                                self.metrics.increment_counter(
                                    "request_reply",
                                    &[
                                        ("target_service", &request.target_service),
                                        ("status", "success"),
                                    ],
                                );

                                info!(
                                    correlation_id = ?correlation_id,
                                    "✓ Request-reply completed successfully"
                                );

                                // Convert timestamp to proto Timestamp
                                let responded_at_timestamp = dt_to_ts(Utc::now());

                                Ok(RequestReplyData {
                                    request_id,
                                    response_payload,
                                    response_headers,
                                    responded_at: Some(responded_at_timestamp),
                                    latency_ms: start.elapsed().as_millis() as i64,
                                })
                            }
                            _ => {
                                // Timeout waiting for reply
                                self.metrics.increment_counter(
                                    "request_reply",
                                    &[
                                        ("target_service", &request.target_service),
                                        ("status", "timeout"),
                                    ],
                                );

                                warn!(
                                    correlation_id = ?correlation_id,
                                    "Request-reply timed out"
                                );

                                Ok(RequestReplyData {
                                    request_id,
                                    response_payload: Vec::new(),
                                    response_headers: HashMap::new(),
                                    responded_at: None,
                                    latency_ms: start.elapsed().as_millis() as i64,
                                })
                            }
                        }
                    }
                    Err(e) => {
                        // Failed to create consumer, return success without waiting
                        warn!("Failed to create reply consumer: {}", e);

                        // Record metrics
                        self.metrics.record_duration(
                            "service_communication.request_reply",
                            start.elapsed(),
                        );
                        self.metrics.increment_counter(
                            "request_reply",
                            &[
                                ("target_service", &request.target_service),
                                ("status", "no_wait"),
                            ],
                        );

                        info!(
                            correlation_id = ?correlation_id,
                            "Request-reply completed (no reply waiting)"
                        );

                        // Convert timestamp to proto Timestamp
                        let responded_at_timestamp = dt_to_ts(Utc::now());

                        Ok(RequestReplyData {
                            request_id,
                            response_payload: Vec::new(),
                            response_headers: HashMap::new(),
                            responded_at: Some(responded_at_timestamp),
                            latency_ms: start.elapsed().as_millis() as i64,
                        })
                    }
                }
            }
            Err(err) => {
                error!(
                    correlation_id = ?correlation_id,
                    target_service = %request.target_service,
                    error = %err,
                    "Failed to send request to Kafka"
                );

                // Record metrics
                self.metrics.increment_counter(
                    "request_reply",
                    &[
                        ("target_service", &request.target_service),
                        ("status", "failed"),
                    ],
                );

                Err(service_communication_error(
                    &request.target_service,
                    &correlation_id,
                    err,
                ))
            }
        }
    }

    /// Broadcast message to multiple services
    #[instrument(skip(self, request), fields(correlation_id, target_count = request.target_services.len()))]
    pub async fn broadcast_message(
        &self,
        request: BroadcastMessageRequest,
    ) -> Result<BroadcastMessageData> {
        let start = Instant::now();

        // Validate request
        request.validate()?;

        let broadcast_id = generate_uuid_v7_bytes();
        let correlation_id = ensure_correlation_id(&request.correlation_id);
        Span::current().record("correlation_id", uuid_bytes_to_string(&correlation_id));

        let source_service = if request.source_service.is_empty() {
            self.service_name.clone()
        } else {
            request.source_service.clone()
        };

        // Filter out self if exclude_self is true
        let target_services: Vec<&String> = if request.exclude_self {
            request
                .target_services
                .iter()
                .filter(|s| *s != &source_service)
                .collect()
        } else {
            request.target_services.iter().collect()
        };

        // Send to each target service
        let mut sent_count = 0;
        let mut recipient_services = Vec::new();

        for target in &target_services {
            let msg = SendMessageRequest {
                target_service: (*target).clone(),
                message_type: request.message_type.clone(),
                payload: request.payload.clone(),
                headers: request.headers.clone(),
                correlation_id: correlation_id.clone(),
                source_service: source_service.clone(),
                priority: message_priority::NORMAL,
                ttl_ms: 0,
                require_ack: false,
            };

            match self.send_message(msg).await {
                Ok(_) => {
                    sent_count += 1;
                    recipient_services.push((*target).clone());
                }
                Err(e) => {
                    warn!("Failed to broadcast to {}: {}", target, e);
                }
            }
        }

        // Record metrics
        self.metrics
            .record_duration("service_communication.broadcast_message", start.elapsed());
        self.metrics.increment_counter(
            "broadcast_messages_total",
            &[("recipients", &sent_count.to_string())],
        );

        info!(
            correlation_id = ?correlation_id,
            recipients = sent_count,
            "✓ Broadcast completed"
        );

        // Convert timestamp to proto Timestamp
        let broadcast_at_timestamp = dt_to_ts(Utc::now());

        Ok(BroadcastMessageData {
            broadcast_id,
            recipients_count: sent_count,
            recipient_services,
            broadcast_at: Some(broadcast_at_timestamp),
        })
    }

    /// Get message status
    #[instrument(skip(self, request), fields(correlation_id, message_id = ?request.message_id))]
    pub async fn get_message_status(
        &self,
        request: GetMessageStatusRequest,
    ) -> Result<GetMessageStatusData> {
        // Validate request
        request.validate()?;

        let correlation_id = ensure_correlation_id(&request.correlation_id);
        Span::current().record("correlation_id", uuid_bytes_to_string(&correlation_id));

        match self.repository.get_message(&request.message_id).await? {
            Some(record) => Ok(GetMessageStatusData {
                found: true,
                message_id: record.message_id,
                status: record.status,
                created_at: record.created_at,
                delivered_at: record.delivered_at,
                retry_count: record.retry_count,
                error_message: record.error_message,
            }),
            None => Ok(GetMessageStatusData {
                found: false,
                message_id: request.message_id,
                status: message_status::UNSPECIFIED,
                created_at: None,
                delivered_at: None,
                retry_count: 0,
                error_message: String::new(),
            }),
        }
    }

    /// Subscribe to messages from a service
    #[instrument(skip(self, request), fields(correlation_id, service_name = %request.service_name))]
    pub async fn subscribe_to_service(
        &self,
        request: SubscribeToServiceRequest,
    ) -> Result<ReceiverStream<Result<ServiceMessage>>> {
        // Validate request
        request.validate()?;

        // Record correlation_id in span if not empty
        if !request.correlation_id.is_empty() {
            Span::current().record(
                "correlation_id",
                uuid_bytes_to_string(&request.correlation_id),
            );
        }

        let (tx, rx) = mpsc::channel(100);

        // Get historical messages from ScyllaDB
        let from_timestamp = request
            .from_timestamp
            .map(|ts| chrono::DateTime::from_timestamp(ts.seconds, 0).unwrap_or_default());

        let messages = self
            .repository
            .get_messages_by_service(&request.service_name, from_timestamp, 1000)
            .await?;

        let message_types = request.message_types.clone();
        let service_name = request.service_name.clone();
        let brokers = self.brokers.clone();
        let consumer_group = if request.consumer_id.is_empty() {
            format!(
                "subscription-{}-{}",
                service_name,
                generate_uuid_v7_string()
            )
        } else {
            uuid_bytes_to_string(&request.consumer_id)
        };

        // Send historical messages and then start real-time subscription
        tokio::spawn(async move {
            // Send historical messages first
            for record in messages {
                // Filter by message type if specified
                if !message_types.is_empty() && !message_types.contains(&record.message_type) {
                    continue;
                }

                let service_message = ServiceMessage {
                    message_id: record.message_id,
                    source_service: record.source_service,
                    target_service: record.target_service,
                    message_type: record.message_type,
                    payload: record.payload,
                    headers: record.headers,
                    correlation_id: record.correlation_id,
                    priority: record.priority,
                    sent_at: record.sent_at,
                    received_at: Some(dt_to_ts(chrono::Utc::now())),
                };

                if tx.send(Ok(service_message)).await.is_err() {
                    return;
                }
            }

            // Real-time subscription via Kafka consumer
            let topic = format!(
                "service-{}-messages",
                service_name.to_lowercase().replace("-", "_")
            );

            match crate::infrastructure::KafkaConsumer::new(&brokers, &consumer_group) {
                Ok(consumer) => {
                    if let Err(e) = consumer.subscribe(&[&topic]) {
                        tracing::warn!("Failed to subscribe to topic {}: {}", topic, e);
                        return;
                    }

                    tracing::info!(
                        topic = %topic,
                        consumer_group = %consumer_group,
                        "Started real-time subscription"
                    );

                    use rdkafka::message::Headers;
                    use rdkafka::Message;
                    let stream_consumer = consumer.as_stream();
                    let poll_timeout = std::time::Duration::from_millis(100);

                    loop {
                        match tokio::time::timeout(poll_timeout, stream_consumer.recv()).await {
                            Ok(Ok(msg)) => {
                                // Parse message
                                let payload = msg.payload().unwrap_or(&[]).to_vec();
                                let message_key =
                                    msg.key().map(|k| String::from_utf8_lossy(k).to_string());

                                // Extract headers
                                let mut headers_map = std::collections::HashMap::new();
                                let mut correlation_id = None;
                                let mut source_service = String::new();
                                let mut message_type = String::new();
                                let mut priority = message_priority::NORMAL;

                                if let Some(headers) = msg.headers() {
                                    for i in 0..headers.count() {
                                        let h = headers.get(i);
                                        if let Some(v) = h.value {
                                            let value_str = String::from_utf8_lossy(v).to_string();
                                            headers_map
                                                .insert(h.key.to_string(), value_str.clone());

                                            match h.key {
                                                "correlation_id" => {
                                                    correlation_id = Some(v.to_vec())
                                                }
                                                "source_service" => source_service = value_str,
                                                "message_type" => message_type = value_str,
                                                "priority" => {
                                                    priority = match value_str.as_str() {
                                                        "high" | "1" => message_priority::HIGH,
                                                        "urgent" | "2" => message_priority::URGENT,
                                                        _ => message_priority::NORMAL,
                                                    };
                                                }
                                                _ => {}
                                            }
                                        }
                                    }
                                }

                                // Filter by message type if specified
                                if !message_types.is_empty()
                                    && !message_types.contains(&message_type)
                                {
                                    continue;
                                }

                                let message_id = message_key
                                    .and_then(|k| {
                                        crate::infrastructure::try_uuid_string_to_bytes(&k).ok()
                                    })
                                    .unwrap_or_else(generate_uuid_v7_bytes);

                                let service_message = ServiceMessage {
                                    message_id,
                                    source_service,
                                    target_service: service_name.clone(),
                                    message_type,
                                    payload,
                                    headers: headers_map,
                                    correlation_id: correlation_id.unwrap_or_default(),
                                    priority,
                                    sent_at: Some(dt_to_ts(chrono::Utc::now())),
                                    received_at: Some(dt_to_ts(chrono::Utc::now())),
                                };

                                if tx.send(Ok(service_message)).await.is_err() {
                                    tracing::debug!(
                                        "Subscription channel closed, stopping consumer"
                                    );
                                    break;
                                }
                            }
                            Ok(Err(e)) => {
                                tracing::debug!("Consumer error: {}", e);
                            }
                            Err(_) => {
                                // Poll timeout, check if channel is still open
                                if tx.is_closed() {
                                    tracing::debug!(
                                        "Subscription channel closed, stopping consumer"
                                    );
                                    break;
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!("Failed to create Kafka consumer for subscription: {}", e);
                }
            }
        });

        Ok(ReceiverStream::new(rx))
    }
}
