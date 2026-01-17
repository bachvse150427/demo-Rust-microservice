//! Message Publishing Handler
//!
//! gRPC service implementation with Proto ↔ Domain conversion.

// External crates
use std::sync::Arc;
use tonic::{Request, Response, Status};

// Crate modules
use crate::application::{
    business::MessagePublishingService as BusinessService, models::message_publishing::*,
};
use crate::generated::usc::common::v1 as common_proto;
use crate::generated::usc::kafka::v1 as proto;
use crate::generated::usc::kafka::v1::message_publishing_service_server::MessagePublishingService;
use crate::infrastructure::{dt_to_ts, Error, ErrorCode};

/// Message Publishing Handler - Implements gRPC MessagePublishingService trait
#[derive(Clone)]
pub struct MessagePublishingHandler {
    service: Arc<BusinessService>,
}

impl MessagePublishingHandler {
    /// Create new message publishing handler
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
impl MessagePublishingService for MessagePublishingHandler {
    /// Publish message
    async fn publish_message(
        &self,
        request: Request<proto::PublishMessageRequest>,
    ) -> Result<Response<proto::PublishMessageResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: PublishMessageRequest = proto_req.into();

        match self.service.publish_message(domain_req).await {
            Ok(data) => {
                let proto_data: proto::PublishMessageData = data.into();
                let response = proto::PublishMessageResponse {
                    correlation_id,
                    result: Some(proto::publish_message_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::PublishMessageResponse {
                    correlation_id,
                    result: Some(proto::publish_message_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Publish batch
    async fn publish_batch(
        &self,
        request: Request<proto::PublishBatchRequest>,
    ) -> Result<Response<proto::PublishBatchResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: PublishBatchRequest = proto_req.into();

        match self.service.publish_batch(domain_req).await {
            Ok(data) => {
                let proto_data: proto::PublishBatchData = data.into();
                let response = proto::PublishBatchResponse {
                    correlation_id,
                    result: Some(proto::publish_batch_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::PublishBatchResponse {
                    correlation_id,
                    result: Some(proto::publish_batch_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Publish JSON message
    async fn publish_json_message(
        &self,
        request: Request<proto::PublishJsonMessageRequest>,
    ) -> Result<Response<proto::PublishMessageResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: PublishJsonMessageRequest = proto_req.into();

        match self.service.publish_json_message(domain_req).await {
            Ok(data) => {
                let proto_data: proto::PublishMessageData = data.into();
                let response = proto::PublishMessageResponse {
                    correlation_id,
                    result: Some(proto::publish_message_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::PublishMessageResponse {
                    correlation_id,
                    result: Some(proto::publish_message_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Publish with headers
    async fn publish_with_headers(
        &self,
        request: Request<proto::PublishWithHeadersRequest>,
    ) -> Result<Response<proto::PublishMessageResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: PublishWithHeadersRequest = proto_req.into();

        match self.service.publish_with_headers(domain_req).await {
            Ok(data) => {
                let proto_data: proto::PublishMessageData = data.into();
                let response = proto::PublishMessageResponse {
                    correlation_id,
                    result: Some(proto::publish_message_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::PublishMessageResponse {
                    correlation_id,
                    result: Some(proto::publish_message_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }
}
