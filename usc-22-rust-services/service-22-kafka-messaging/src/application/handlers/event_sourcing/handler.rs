//! Event Sourcing Handler
//!
//! gRPC service implementation with Proto ↔ Domain conversion and streaming support.

// External crates
use std::sync::Arc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

// Crate modules
use crate::application::{
    business::EventSourcingService as BusinessService, models::event_sourcing::*,
};
use crate::generated::usc::common::v1 as common_proto;
use crate::generated::usc::kafka::v1 as proto;
use crate::generated::usc::kafka::v1::event_sourcing_service_server::EventSourcingService;
use crate::infrastructure::{dt_to_ts, generate_uuid_v7_bytes, Error, ErrorCode};

/// Event Sourcing Handler - Implements gRPC EventSourcingService trait
#[derive(Clone)]
pub struct EventSourcingHandler {
    service: Arc<BusinessService>,
    brokers: String,
}

impl EventSourcingHandler {
    /// Create new event sourcing handler
    pub fn new(service: Arc<BusinessService>, brokers: String) -> Self {
        Self { service, brokers }
    }

    /// Convert infrastructure Error to proto Error
    fn error_to_proto(e: Error) -> common_proto::Error {
        let code = match e.code() {
            ErrorCode::InvalidInput => "INVALID_INPUT",
            ErrorCode::NotFound => "NOT_FOUND",
            ErrorCode::InternalError => "INTERNAL_ERROR",
            ErrorCode::Unauthorized => "UNAUTHORIZED",
            ErrorCode::DatabaseError => "DATABASE_ERROR",
            ErrorCode::ValidationError => "VALIDATION_ERROR",
            _ => "UNKNOWN",
        };

        common_proto::Error {
            code: code.to_string(),
            message: e.to_string(),
            details: vec![],
            timestamp: Some(dt_to_ts(chrono::Utc::now())),
        }
    }
}

#[tonic::async_trait]
impl EventSourcingService for EventSourcingHandler {
    type SubscribeToEventsStream = ReceiverStream<Result<proto::EventNotification, Status>>;

    /// Store a single event
    async fn store_event(
        &self,
        request: Request<proto::StoreEventRequest>,
    ) -> Result<Response<proto::StoreEventResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: StoreEventRequest = proto_req.into();

        match self.service.store_event(domain_req).await {
            Ok(data) => {
                let proto_data: proto::StoreEventData = data.into();
                let response = proto::StoreEventResponse {
                    correlation_id,
                    result: Some(proto::store_event_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::StoreEventResponse {
                    correlation_id,
                    result: Some(proto::store_event_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Store multiple events atomically
    async fn store_batch_events(
        &self,
        request: Request<proto::StoreBatchEventsRequest>,
    ) -> Result<Response<proto::StoreBatchEventsResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: StoreBatchEventsRequest = proto_req.into();

        match self.service.store_batch_events(domain_req).await {
            Ok(data) => {
                let proto_data: proto::StoreBatchEventsData = data.into();
                let response = proto::StoreBatchEventsResponse {
                    correlation_id,
                    result: Some(proto::store_batch_events_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::StoreBatchEventsResponse {
                    correlation_id,
                    result: Some(proto::store_batch_events_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Get events for an aggregate
    async fn get_events(
        &self,
        request: Request<proto::GetEventsRequest>,
    ) -> Result<Response<proto::GetEventsResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: GetEventsRequest = proto_req.into();

        match self.service.get_events(domain_req).await {
            Ok(data) => {
                let proto_data: proto::GetEventsData = data.into();
                let response = proto::GetEventsResponse {
                    correlation_id,
                    result: Some(proto::get_events_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::GetEventsResponse {
                    correlation_id,
                    result: Some(proto::get_events_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Get events by type
    async fn get_events_by_type(
        &self,
        request: Request<proto::GetEventsByTypeRequest>,
    ) -> Result<Response<proto::GetEventsResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: GetEventsByTypeRequest = proto_req.into();

        match self.service.get_events_by_type(domain_req).await {
            Ok(data) => {
                let proto_data: proto::GetEventsData = data.into();
                let response = proto::GetEventsResponse {
                    correlation_id,
                    result: Some(proto::get_events_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::GetEventsResponse {
                    correlation_id,
                    result: Some(proto::get_events_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Reconstruct aggregate state from events
    async fn reconstruct_state(
        &self,
        request: Request<proto::ReconstructStateRequest>,
    ) -> Result<Response<proto::ReconstructStateResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: ReconstructStateRequest = proto_req.into();

        match self.service.reconstruct_state(domain_req).await {
            Ok(data) => {
                let proto_data: proto::ReconstructStateData = data.into();
                let response = proto::ReconstructStateResponse {
                    correlation_id,
                    result: Some(proto::reconstruct_state_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::ReconstructStateResponse {
                    correlation_id,
                    result: Some(proto::reconstruct_state_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Get a snapshot of aggregate state
    async fn get_snapshot(
        &self,
        request: Request<proto::GetSnapshotRequest>,
    ) -> Result<Response<proto::GetSnapshotResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: GetSnapshotRequest = proto_req.into();

        match self.service.get_snapshot(domain_req).await {
            Ok(data) => {
                let proto_data: proto::GetSnapshotData = data.into();
                let response = proto::GetSnapshotResponse {
                    correlation_id,
                    result: Some(proto::get_snapshot_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::GetSnapshotResponse {
                    correlation_id,
                    result: Some(proto::get_snapshot_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Create a snapshot of aggregate state
    async fn create_snapshot(
        &self,
        request: Request<proto::CreateSnapshotRequest>,
    ) -> Result<Response<proto::CreateSnapshotResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: CreateSnapshotRequest = proto_req.into();

        match self.service.create_snapshot(domain_req).await {
            Ok(data) => {
                let proto_data: proto::CreateSnapshotData = data.into();
                let response = proto::CreateSnapshotResponse {
                    correlation_id,
                    result: Some(proto::create_snapshot_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::CreateSnapshotResponse {
                    correlation_id,
                    result: Some(proto::create_snapshot_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Subscribe to events (streaming)
    async fn subscribe_to_events(
        &self,
        request: Request<proto::SubscribeToEventsRequest>,
    ) -> Result<Response<Self::SubscribeToEventsStream>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let consumer_group = proto_req.consumer_group.clone();
        let aggregate_types = proto_req.aggregate_types.clone();
        let event_types = proto_req.event_types.clone();

        tracing::info!(
            correlation_id = ?correlation_id,
            consumer_group = ?consumer_group,
            aggregate_types = ?aggregate_types,
            event_types = ?event_types,
            "Starting event subscription stream"
        );

        // Create channel for streaming
        use tokio::sync::mpsc;
        let (tx, rx) = mpsc::channel(1024);

        let brokers = self.brokers.clone();

        // Spawn task for real-time event streaming
        tokio::spawn(async move {
            // Build topic list from aggregate types
            let topics: Vec<String> = if aggregate_types.is_empty() {
                vec!["events".to_string()]
            } else {
                aggregate_types
                    .iter()
                    .map(|t| format!("events-{}", t.to_lowercase().replace("-", "_")))
                    .collect()
            };
            let topics_refs: Vec<&str> = topics.iter().map(|s| s.as_str()).collect();

            // Use consumer_group or default
            let group = consumer_group
                .as_deref()
                .unwrap_or("event-sourcing-default");

            match crate::infrastructure::KafkaConsumer::new(&brokers, group) {
                Ok(consumer) => {
                    if let Err(e) = consumer.subscribe(&topics_refs) {
                        tracing::warn!("Failed to subscribe to event topics: {}", e);
                        return;
                    }

                    tracing::info!(
                        topics = ?topics,
                        consumer_group = ?consumer_group,
                        "Event subscription consumer started"
                    );

                    use rdkafka::message::Headers;
                    use rdkafka::Message;
                    let stream_consumer = consumer.as_stream();
                    let poll_timeout = std::time::Duration::from_millis(100);

                    loop {
                        match tokio::time::timeout(poll_timeout, stream_consumer.recv()).await {
                            Ok(Ok(msg)) => {
                                // Parse event from Kafka message
                                let payload = msg.payload().unwrap_or(&[]).to_vec();

                                // Extract headers
                                let mut event_type = String::new();
                                let mut aggregate_id = Vec::new();
                                let mut aggregate_type = String::new();
                                let mut event_id = Vec::new();
                                let mut sequence_number: i64 = 0;
                                let global_position: i64 = msg.offset();
                                let mut correlation_id_opt = None;
                                let mut metadata = std::collections::HashMap::new();

                                if let Some(headers) = msg.headers() {
                                    for i in 0..headers.count() {
                                        let h = headers.get(i);
                                        if let Some(v) = h.value {
                                            match h.key {
                                                "event_type" => {
                                                    event_type =
                                                        String::from_utf8_lossy(v).to_string()
                                                }
                                                "aggregate_id" => aggregate_id = v.to_vec(),
                                                "aggregate_type" => {
                                                    aggregate_type =
                                                        String::from_utf8_lossy(v).to_string()
                                                }
                                                "event_id" => event_id = v.to_vec(),
                                                "sequence_number" => {
                                                    if let Ok(s) =
                                                        String::from_utf8_lossy(v).parse::<i64>()
                                                    {
                                                        sequence_number = s;
                                                    }
                                                }
                                                "correlation_id" => {
                                                    correlation_id_opt = Some(v.to_vec())
                                                }
                                                _ => {
                                                    metadata.insert(
                                                        h.key.to_string(),
                                                        String::from_utf8_lossy(v).to_string(),
                                                    );
                                                }
                                            }
                                        }
                                    }
                                }

                                // Filter by event_types if specified
                                if !event_types.is_empty() && !event_types.contains(&event_type) {
                                    continue;
                                }

                                // Generate event_id if not provided
                                if event_id.is_empty() {
                                    event_id = generate_uuid_v7_bytes();
                                }

                                // Generate correlation_id if not provided
                                let correlation_id =
                                    correlation_id_opt.unwrap_or_else(generate_uuid_v7_bytes);

                                let now = chrono::Utc::now();
                                let stored_event = StoredEvent {
                                    event_id,
                                    aggregate_id,
                                    aggregate_type,
                                    event_type,
                                    event_data: payload,
                                    metadata,
                                    sequence_number,
                                    global_position,
                                    correlation_id,
                                    causation_id: None,
                                    source_service: None,
                                    created_at: Some(dt_to_ts(now)),
                                };

                                let notification = EventNotification {
                                    event: Some(stored_event),
                                    global_position,
                                    received_at: Some(dt_to_ts(now)),
                                };

                                let proto_notification: proto::EventNotification =
                                    notification.into();

                                if tx.send(Ok(proto_notification)).await.is_err() {
                                    tracing::debug!(
                                        "Event subscription channel closed, stopping consumer"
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
                                        "Event subscription channel closed, stopping consumer"
                                    );
                                    break;
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        "Failed to create Kafka consumer for event subscription: {}",
                        e
                    );
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}
