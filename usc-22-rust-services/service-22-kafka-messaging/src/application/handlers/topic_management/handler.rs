//! Topic Management Handler
//!
//! gRPC service implementation with Proto ↔ Domain conversion.

// External crates
use std::sync::Arc;
use tonic::{Request, Response, Status};

// Crate modules
use crate::application::{
    business::TopicManagementService as BusinessService, models::topic_management::*,
};
use crate::generated::usc::common::v1 as common_proto;
use crate::generated::usc::kafka::v1 as proto;
use crate::generated::usc::kafka::v1::topic_management_service_server::TopicManagementService;
use crate::infrastructure::{dt_to_ts, Error, ErrorCode};

/// Topic Management Handler - Implements gRPC TopicManagementService trait
#[derive(Clone)]
pub struct TopicManagementHandler {
    service: Arc<BusinessService>,
}

impl TopicManagementHandler {
    /// Create new topic management handler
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
impl TopicManagementService for TopicManagementHandler {
    /// Create topic
    async fn create_topic(
        &self,
        request: Request<proto::CreateTopicRequest>,
    ) -> Result<Response<proto::CreateTopicResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: CreateTopicRequest = proto_req.into();

        match self.service.create_topic(domain_req).await {
            Ok(data) => {
                let proto_data: proto::CreateTopicData = data.into();
                let response = proto::CreateTopicResponse {
                    correlation_id,
                    result: Some(proto::create_topic_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::CreateTopicResponse {
                    correlation_id,
                    result: Some(proto::create_topic_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Delete topic
    async fn delete_topic(
        &self,
        request: Request<proto::DeleteTopicRequest>,
    ) -> Result<Response<proto::DeleteTopicResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: DeleteTopicRequest = proto_req.into();

        match self.service.delete_topic(domain_req).await {
            Ok(data) => {
                let proto_data: proto::DeleteTopicData = data.into();
                let response = proto::DeleteTopicResponse {
                    correlation_id,
                    result: Some(proto::delete_topic_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::DeleteTopicResponse {
                    correlation_id,
                    result: Some(proto::delete_topic_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// List topics
    async fn list_topics(
        &self,
        request: Request<proto::ListTopicsRequest>,
    ) -> Result<Response<proto::ListTopicsResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: ListTopicsRequest = proto_req.into();

        match self.service.list_topics(domain_req).await {
            Ok(data) => {
                let proto_data: proto::ListTopicsData = data.into();
                let response = proto::ListTopicsResponse {
                    correlation_id,
                    result: Some(proto::list_topics_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::ListTopicsResponse {
                    correlation_id,
                    result: Some(proto::list_topics_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Get topic info
    async fn get_topic_info(
        &self,
        request: Request<proto::GetTopicInfoRequest>,
    ) -> Result<Response<proto::GetTopicInfoResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: GetTopicInfoRequest = proto_req.into();

        match self.service.get_topic_info(domain_req).await {
            Ok(data) => {
                let proto_data: proto::GetTopicInfoData = data.into();
                let response = proto::GetTopicInfoResponse {
                    correlation_id,
                    result: Some(proto::get_topic_info_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::GetTopicInfoResponse {
                    correlation_id,
                    result: Some(proto::get_topic_info_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Update topic config
    async fn update_topic_config(
        &self,
        request: Request<proto::UpdateTopicConfigRequest>,
    ) -> Result<Response<proto::UpdateTopicConfigResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: UpdateTopicConfigRequest = proto_req.into();

        match self.service.update_topic_config(domain_req).await {
            Ok(data) => {
                let proto_data: proto::UpdateTopicConfigData = data.into();
                let response = proto::UpdateTopicConfigResponse {
                    correlation_id,
                    result: Some(proto::update_topic_config_response::Result::Data(
                        proto_data,
                    )),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::UpdateTopicConfigResponse {
                    correlation_id,
                    result: Some(proto::update_topic_config_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }
}
