//! Consumer Group Management Handler
//!
//! gRPC service implementation with Proto ↔ Domain conversion.

// External crates
use std::sync::Arc;
use tonic::{Request, Response, Status};

// Crate modules
use crate::application::{
    business::ConsumerGroupManagementService as BusinessService,
    models::consumer_group_management::*,
};
use crate::generated::usc::common::v1 as common_proto;
use crate::generated::usc::kafka::v1 as proto;
use crate::generated::usc::kafka::v1::consumer_group_management_service_server::ConsumerGroupManagementService;
use crate::infrastructure::{dt_to_ts, Error, ErrorCode};

/// Consumer Group Management Handler - Implements gRPC ConsumerGroupManagementService trait
#[derive(Clone)]
pub struct ConsumerGroupManagementHandler {
    service: Arc<BusinessService>,
}

impl ConsumerGroupManagementHandler {
    /// Create new consumer group management handler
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
impl ConsumerGroupManagementService for ConsumerGroupManagementHandler {
    /// Create consumer group
    async fn create_consumer_group(
        &self,
        request: Request<proto::CreateConsumerGroupRequest>,
    ) -> Result<Response<proto::CreateConsumerGroupResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: CreateConsumerGroupRequest = proto_req.into();

        match self.service.create_consumer_group(domain_req).await {
            Ok(data) => {
                let proto_data: proto::CreateConsumerGroupData = data.into();
                let response = proto::CreateConsumerGroupResponse {
                    correlation_id,
                    result: Some(proto::create_consumer_group_response::Result::Data(
                        proto_data,
                    )),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::CreateConsumerGroupResponse {
                    correlation_id,
                    result: Some(proto::create_consumer_group_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Delete consumer group
    async fn delete_consumer_group(
        &self,
        request: Request<proto::DeleteConsumerGroupRequest>,
    ) -> Result<Response<proto::DeleteConsumerGroupResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: DeleteConsumerGroupRequest = proto_req.into();

        match self.service.delete_consumer_group(domain_req).await {
            Ok(_) => {
                let proto_data = proto::DeleteConsumerGroupData {
                    success: true,
                    deleted_at: Some(dt_to_ts(chrono::Utc::now())),
                };
                let response = proto::DeleteConsumerGroupResponse {
                    correlation_id,
                    result: Some(proto::delete_consumer_group_response::Result::Data(
                        proto_data,
                    )),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::DeleteConsumerGroupResponse {
                    correlation_id,
                    result: Some(proto::delete_consumer_group_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// List consumer groups
    async fn list_consumer_groups(
        &self,
        request: Request<proto::ListConsumerGroupsRequest>,
    ) -> Result<Response<proto::ListConsumerGroupsResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: ListConsumerGroupsRequest = proto_req.into();

        match self.service.list_consumer_groups(domain_req).await {
            Ok(data) => {
                let proto_data: proto::ListConsumerGroupsData = data.into();
                let response = proto::ListConsumerGroupsResponse {
                    correlation_id,
                    result: Some(proto::list_consumer_groups_response::Result::Data(
                        proto_data,
                    )),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::ListConsumerGroupsResponse {
                    correlation_id,
                    result: Some(proto::list_consumer_groups_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Get consumer group info
    async fn get_consumer_group_info(
        &self,
        request: Request<proto::GetConsumerGroupInfoRequest>,
    ) -> Result<Response<proto::GetConsumerGroupInfoResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: GetConsumerGroupInfoRequest = proto_req.into();

        match self.service.get_consumer_group_info(domain_req).await {
            Ok(data) => {
                let proto_data: proto::GetConsumerGroupInfoData = data.into();
                let response = proto::GetConsumerGroupInfoResponse {
                    correlation_id,
                    result: Some(proto::get_consumer_group_info_response::Result::Data(
                        proto_data,
                    )),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::GetConsumerGroupInfoResponse {
                    correlation_id,
                    result: Some(proto::get_consumer_group_info_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Reset consumer group offset
    async fn reset_consumer_group_offset(
        &self,
        request: Request<proto::ResetConsumerGroupOffsetRequest>,
    ) -> Result<Response<proto::ResetConsumerGroupOffsetResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: ResetConsumerGroupOffsetRequest = proto_req.into();

        match self.service.reset_consumer_group_offset(domain_req).await {
            Ok(_) => {
                let proto_data = proto::ResetConsumerGroupOffsetData {
                    success: true,
                    new_offset: 0,
                    reset_at: Some(dt_to_ts(chrono::Utc::now())),
                };
                let response = proto::ResetConsumerGroupOffsetResponse {
                    correlation_id,
                    result: Some(proto::reset_consumer_group_offset_response::Result::Data(
                        proto_data,
                    )),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::ResetConsumerGroupOffsetResponse {
                    correlation_id,
                    result: Some(proto::reset_consumer_group_offset_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }
}
