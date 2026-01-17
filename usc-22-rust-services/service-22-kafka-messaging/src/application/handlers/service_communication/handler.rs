//! Service Communication gRPC Handler
//!
//! Implements the ServiceCommunication gRPC service with Proto ↔ Domain conversion.

// External crates
use std::pin::Pin;
use std::sync::Arc;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status};
use tracing::{debug, error, info, instrument};

// Crate modules
use crate::application::{
    business::service_communication::ServiceCommunicationService,
    models::service_communication::models::{
        BroadcastMessageRequest, GetMessageStatusRequest, RequestReplyRequest,
        SendBatchMessagesRequest, SendMessageRequest, SubscribeToServiceRequest,
    },
};
use crate::generated::usc::common::v1 as common_proto;
use crate::generated::usc::kafka::v1 as proto;
use crate::generated::usc::kafka::v1::service_communication_service_server::ServiceCommunicationService as ProtoServiceCommunicationService;
use crate::infrastructure::{dt_to_ts, uuid_bytes_to_string, Error, ErrorCode};

/// Service Communication gRPC Handler
#[derive(Clone)]
pub struct ServiceCommunicationHandler {
    service: Arc<ServiceCommunicationService>,
}

impl ServiceCommunicationHandler {
    /// Create a new handler
    pub fn new(service: Arc<ServiceCommunicationService>) -> Self {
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
impl ProtoServiceCommunicationService for ServiceCommunicationHandler {
    /// Send a message to a target service
    #[instrument(skip(self, request), fields(target_service))]
    async fn send_message(
        &self,
        request: Request<proto::SendMessageRequest>,
    ) -> Result<Response<proto::SendMessageResponse>, Status> {
        let proto_request = request.into_inner();
        let correlation_id = proto_request.correlation_id.clone();
        tracing::Span::current().record("target_service", &proto_request.target_service);

        debug!(
            "SendMessage request: target={}",
            proto_request.target_service
        );

        let domain_request: SendMessageRequest = proto_request.into();

        match self.service.send_message(domain_request).await {
            Ok(data) => {
                info!(
                    "Message sent successfully: id={}",
                    uuid_bytes_to_string(&data.message_id)
                );
                let proto_data: proto::SendMessageData = data.into();
                let response = proto::SendMessageResponse {
                    correlation_id,
                    result: Some(proto::send_message_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                error!("SendMessage failed: {}", e);
                let proto_error = Self::error_to_proto(e);
                let response = proto::SendMessageResponse {
                    correlation_id,
                    result: Some(proto::send_message_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Send batch messages
    #[instrument(skip(self, request), fields(batch_size))]
    async fn send_batch_messages(
        &self,
        request: Request<proto::SendBatchMessagesRequest>,
    ) -> Result<Response<proto::SendBatchMessagesResponse>, Status> {
        let proto_request = request.into_inner();
        let correlation_id = proto_request.correlation_id.clone();
        tracing::Span::current().record("batch_size", proto_request.messages.len());

        debug!(
            "SendBatchMessages request: count={}",
            proto_request.messages.len()
        );

        let domain_request: SendBatchMessagesRequest = proto_request.into();

        match self.service.send_batch_messages(domain_request).await {
            Ok(data) => {
                info!(
                    "Batch messages sent: sent={}, failed={}",
                    data.sent_count, data.failed_count
                );
                let proto_data: proto::SendBatchMessagesData = data.into();
                let response = proto::SendBatchMessagesResponse {
                    correlation_id,
                    result: Some(proto::send_batch_messages_response::Result::Data(
                        proto_data,
                    )),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                error!("SendBatchMessages failed: {}", e);
                let proto_error = Self::error_to_proto(e);
                let response = proto::SendBatchMessagesResponse {
                    correlation_id,
                    result: Some(proto::send_batch_messages_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Request-Reply pattern
    #[instrument(skip(self, request), fields(target_service))]
    async fn request_reply(
        &self,
        request: Request<proto::RequestReplyRequest>,
    ) -> Result<Response<proto::RequestReplyResponse>, Status> {
        let proto_request = request.into_inner();
        let correlation_id = proto_request.correlation_id.clone();
        tracing::Span::current().record("target_service", &proto_request.target_service);

        debug!(
            "RequestReply request: target={}, type={}",
            proto_request.target_service, proto_request.request_type
        );

        let domain_request: RequestReplyRequest = proto_request.into();

        match self.service.request_reply(domain_request).await {
            Ok(data) => {
                info!(
                    "RequestReply completed: id={}",
                    uuid_bytes_to_string(&data.request_id)
                );
                let proto_data: proto::RequestReplyData = data.into();
                let response = proto::RequestReplyResponse {
                    correlation_id,
                    result: Some(proto::request_reply_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                error!("RequestReply failed: {}", e);
                let proto_error = Self::error_to_proto(e);
                let response = proto::RequestReplyResponse {
                    correlation_id,
                    result: Some(proto::request_reply_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Broadcast message to multiple services
    #[instrument(skip(self, request), fields(target_count))]
    async fn broadcast_message(
        &self,
        request: Request<proto::BroadcastMessageRequest>,
    ) -> Result<Response<proto::BroadcastMessageResponse>, Status> {
        let proto_request = request.into_inner();
        let correlation_id = proto_request.correlation_id.clone();
        tracing::Span::current().record("target_count", proto_request.target_services.len());

        debug!(
            "BroadcastMessage request: targets={:?}",
            proto_request.target_services
        );

        let domain_request: BroadcastMessageRequest = proto_request.into();

        match self.service.broadcast_message(domain_request).await {
            Ok(data) => {
                info!(
                    "Broadcast completed: id={}, recipients={}",
                    uuid_bytes_to_string(&data.broadcast_id),
                    data.recipients_count
                );
                let proto_data: proto::BroadcastMessageData = data.into();
                let response = proto::BroadcastMessageResponse {
                    correlation_id,
                    result: Some(proto::broadcast_message_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                error!("BroadcastMessage failed: {}", e);
                let proto_error = Self::error_to_proto(e);
                let response = proto::BroadcastMessageResponse {
                    correlation_id,
                    result: Some(proto::broadcast_message_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Get message status
    #[instrument(skip(self, request), fields(message_id))]
    async fn get_message_status(
        &self,
        request: Request<proto::GetMessageStatusRequest>,
    ) -> Result<Response<proto::GetMessageStatusResponse>, Status> {
        let proto_request = request.into_inner();
        let correlation_id = proto_request.correlation_id.clone();

        debug!("GetMessageStatus request");

        let domain_request: GetMessageStatusRequest = proto_request.into();

        match self.service.get_message_status(domain_request).await {
            Ok(data) => {
                info!("GetMessageStatus completed: found={}", data.found);
                let proto_data: proto::GetMessageStatusData = data.into();
                let response = proto::GetMessageStatusResponse {
                    correlation_id,
                    result: Some(proto::get_message_status_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                error!("GetMessageStatus failed: {}", e);
                let proto_error = Self::error_to_proto(e);
                let response = proto::GetMessageStatusResponse {
                    correlation_id,
                    result: Some(proto::get_message_status_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Subscribe to messages from a service (streaming)
    type SubscribeToServiceStream =
        Pin<Box<dyn Stream<Item = Result<proto::ServiceMessage, Status>> + Send>>;

    #[instrument(skip(self, request), fields(service_name))]
    async fn subscribe_to_service(
        &self,
        request: Request<proto::SubscribeToServiceRequest>,
    ) -> Result<Response<Self::SubscribeToServiceStream>, Status> {
        let proto_request = request.into_inner();
        tracing::Span::current().record("service_name", &proto_request.service_name);

        debug!(
            "SubscribeToService request: service={}",
            proto_request.service_name
        );

        let domain_request: SubscribeToServiceRequest = proto_request.into();

        match self.service.subscribe_to_service(domain_request).await {
            Ok(stream) => {
                info!("Subscription started");

                // Convert domain stream to proto stream
                let proto_stream = stream.map(|result| match result {
                    Ok(msg) => {
                        let proto_msg: proto::ServiceMessage = msg.into();
                        Ok(proto_msg)
                    }
                    Err(e) => Err(Status::internal(e.to_string())),
                });

                Ok(Response::new(Box::pin(proto_stream)))
            }
            Err(e) => {
                error!("SubscribeToService failed: {}", e);
                Err(Status::internal(e.to_string()))
            }
        }
    }
}
