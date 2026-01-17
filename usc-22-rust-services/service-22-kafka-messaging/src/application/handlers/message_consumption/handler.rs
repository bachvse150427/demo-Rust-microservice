//! Message Consumption Handler
//!
//! gRPC service implementation with Proto ↔ Domain conversion and streaming support.

// External crates
use std::sync::Arc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status};

// Crate modules
use crate::application::{
    business::MessageConsumptionService as BusinessService, models::message_consumption::*,
};
use crate::generated::usc::common::v1 as common_proto;
use crate::generated::usc::kafka::v1 as proto;
use crate::generated::usc::kafka::v1::message_consumption_service_server::MessageConsumptionService;
use crate::infrastructure::{dt_to_ts, Error, ErrorCode};

/// Message Consumption Handler - Implements gRPC MessageConsumptionService trait
#[derive(Clone)]
pub struct MessageConsumptionHandler {
    service: Arc<BusinessService>,
}

impl MessageConsumptionHandler {
    /// Create new message consumption handler
    pub fn new(service: Arc<BusinessService>) -> Self {
        Self { service }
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
impl MessageConsumptionService for MessageConsumptionHandler {
    type SubscribeStream = ReceiverStream<Result<proto::ConsumedMessage, Status>>;
    type SubscribeWithOffsetStream = ReceiverStream<Result<proto::ConsumedMessage, Status>>;
    type SubscribeToPartitionStream = ReceiverStream<Result<proto::ConsumedMessage, Status>>;

    /// Subscribe to topic (streaming)
    async fn subscribe(
        &self,
        request: Request<proto::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let domain_req: SubscribeRequest = request.into_inner().into();
        match self.service.subscribe(domain_req).await {
            Ok(domain_stream) => {
                // Convert domain stream to proto stream
                // Use larger buffer (1024) for high-throughput scenarios
                // This reduces backpressure and improves performance for burst traffic
                use tokio::sync::mpsc;
                let (tx, rx) = mpsc::channel(1024);

                tokio::spawn(async move {
                    let mut stream = domain_stream;
                    while let Some(result) = stream.next().await {
                        match result {
                            Ok(domain_msg) => {
                                let proto_msg: proto::ConsumedMessage = domain_msg.into();
                                if tx.send(Ok(proto_msg)).await.is_err() {
                                    break;
                                }
                            }
                            Err(e) => {
                                let _ = tx
                                    .send(Err(Status::internal(format!("Stream error: {}", e))))
                                    .await;
                                break;
                            }
                        }
                    }
                });

                Ok(Response::new(ReceiverStream::new(rx)))
            }
            Err(e) => Err(Status::internal(format!("Subscribe failed: {}", e))),
        }
    }

    /// Subscribe with offset (streaming)
    async fn subscribe_with_offset(
        &self,
        request: Request<proto::SubscribeWithOffsetRequest>,
    ) -> Result<Response<Self::SubscribeWithOffsetStream>, Status> {
        let domain_req: SubscribeWithOffsetRequest = request.into_inner().into();
        if let Err(e) = domain_req.validate() {
            return Err(Status::invalid_argument(format!(
                "Invalid subscribe_with_offset request: {}",
                e
            )));
        }
        // Convert to SubscribeRequest for now (same logic)
        let subscribe_req = SubscribeRequest {
            correlation_id: domain_req.correlation_id,
            topic: domain_req.topic,
            consumer_group: domain_req.consumer_group,
            consumer_id: domain_req.consumer_id,
            auto_commit: domain_req.auto_commit,
            max_messages: domain_req.max_messages,
            timeout_ms: domain_req.timeout_ms,
            source_service: domain_req.source_service,
            event_types: vec![],
        };

        match self.service.subscribe(subscribe_req).await {
            Ok(domain_stream) => {
                // Use larger buffer (1024) for high-throughput scenarios
                use tokio::sync::mpsc;
                let (tx, rx) = mpsc::channel(1024);

                tokio::spawn(async move {
                    let mut stream = domain_stream;
                    while let Some(result) = stream.next().await {
                        match result {
                            Ok(domain_msg) => {
                                let proto_msg: proto::ConsumedMessage = domain_msg.into();
                                if tx.send(Ok(proto_msg)).await.is_err() {
                                    break;
                                }
                            }
                            Err(e) => {
                                let _ = tx
                                    .send(Err(Status::internal(format!("Stream error: {}", e))))
                                    .await;
                                break;
                            }
                        }
                    }
                });

                Ok(Response::new(ReceiverStream::new(rx)))
            }
            Err(e) => Err(Status::internal(format!(
                "Subscribe with offset failed: {}",
                e
            ))),
        }
    }

    /// Subscribe to partition (streaming)
    async fn subscribe_to_partition(
        &self,
        request: Request<proto::SubscribeToPartitionRequest>,
    ) -> Result<Response<Self::SubscribeToPartitionStream>, Status> {
        let domain_req: SubscribeToPartitionRequest = request.into_inner().into();
        if let Err(e) = domain_req.validate() {
            return Err(Status::invalid_argument(format!(
                "Invalid subscribe_to_partition request: {}",
                e
            )));
        }
        // Convert to SubscribeRequest for now (same logic)
        let subscribe_req = SubscribeRequest {
            correlation_id: domain_req.correlation_id,
            topic: domain_req.topic,
            consumer_group: domain_req.consumer_group,
            consumer_id: domain_req.consumer_id,
            auto_commit: domain_req.auto_commit,
            max_messages: domain_req.max_messages,
            timeout_ms: domain_req.timeout_ms,
            source_service: domain_req.source_service,
            event_types: vec![],
        };

        match self.service.subscribe(subscribe_req).await {
            Ok(domain_stream) => {
                // Use larger buffer (1024) for high-throughput scenarios
                use tokio::sync::mpsc;
                let (tx, rx) = mpsc::channel(1024);

                tokio::spawn(async move {
                    let mut stream = domain_stream;
                    while let Some(result) = stream.next().await {
                        match result {
                            Ok(domain_msg) => {
                                let proto_msg: proto::ConsumedMessage = domain_msg.into();
                                if tx.send(Ok(proto_msg)).await.is_err() {
                                    break;
                                }
                            }
                            Err(e) => {
                                let _ = tx
                                    .send(Err(Status::internal(format!("Stream error: {}", e))))
                                    .await;
                                break;
                            }
                        }
                    }
                });

                Ok(Response::new(ReceiverStream::new(rx)))
            }
            Err(e) => Err(Status::internal(format!(
                "Subscribe to partition failed: {}",
                e
            ))),
        }
    }

    /// Commit offset
    async fn commit_offset(
        &self,
        request: Request<proto::CommitOffsetRequest>,
    ) -> Result<Response<proto::CommitOffsetResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: CommitOffsetRequest = proto_req.into();

        match self.service.commit_offset(domain_req).await {
            Ok(data) => {
                let proto_data: proto::CommitOffsetData = data.into();
                let response = proto::CommitOffsetResponse {
                    correlation_id,
                    result: Some(proto::commit_offset_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::CommitOffsetResponse {
                    correlation_id,
                    result: Some(proto::commit_offset_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Handle failed message by moving to DLQ
    async fn handle_failed_message(
        &self,
        request: Request<proto::HandleFailedMessageRequest>,
    ) -> Result<Response<proto::HandleFailedMessageResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: HandleFailedMessageRequest = proto_req.into();

        match self.service.handle_failed_message(domain_req).await {
            Ok(data) => {
                let proto_data: proto::HandleFailedMessageData = data.into();
                let response = proto::HandleFailedMessageResponse {
                    correlation_id,
                    result: Some(proto::handle_failed_message_response::Result::Data(
                        proto_data,
                    )),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::HandleFailedMessageResponse {
                    correlation_id,
                    result: Some(proto::handle_failed_message_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Retry a failed message from DLQ
    async fn retry_message(
        &self,
        request: Request<proto::RetryMessageRequest>,
    ) -> Result<Response<proto::RetryMessageResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: RetryMessageRequest = proto_req.into();

        match self.service.retry_message(domain_req).await {
            Ok(data) => {
                let proto_data: proto::RetryMessageData = data.into();
                let response = proto::RetryMessageResponse {
                    correlation_id,
                    result: Some(proto::retry_message_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::RetryMessageResponse {
                    correlation_id,
                    result: Some(proto::retry_message_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// List DLQ messages for a topic
    async fn list_dlq_messages(
        &self,
        request: Request<proto::ListDlqMessagesRequest>,
    ) -> Result<Response<proto::ListDlqMessagesResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: ListDlqMessagesRequest = proto_req.into();

        match self.service.list_dlq_messages(domain_req).await {
            Ok(data) => {
                let proto_data: proto::ListDlqMessagesData = data.into();
                let response = proto::ListDlqMessagesResponse {
                    correlation_id,
                    result: Some(proto::list_dlq_messages_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::ListDlqMessagesResponse {
                    correlation_id,
                    result: Some(proto::list_dlq_messages_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }
}
