//! Monitoring Handler
//!
//! gRPC service implementation with Proto ↔ Domain conversion.

// External crates
use std::sync::Arc;
use tonic::{Request, Response, Status};

// Crate modules
use crate::application::{business::MonitoringService as BusinessService, models::monitoring::*};
use crate::generated::usc::common::v1 as common_proto;
use crate::generated::usc::kafka::v1 as proto;
use crate::generated::usc::kafka::v1::monitoring_service_server::MonitoringService;
use crate::infrastructure::{dt_to_ts, Error, ErrorCode};

/// Monitoring Handler - Implements gRPC MonitoringService trait
#[derive(Clone)]
pub struct MonitoringHandler {
    service: Arc<BusinessService>,
}

impl MonitoringHandler {
    /// Create new monitoring handler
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
impl MonitoringService for MonitoringHandler {
    /// Get metrics
    async fn get_metrics(
        &self,
        request: Request<proto::GetMetricsRequest>,
    ) -> Result<Response<proto::GetMetricsResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();

        // Convert proto → domain
        let domain_req: GetMetricsRequest = proto_req.into();

        match self.service.get_metrics(domain_req).await {
            Ok(data) => {
                let proto_data: proto::GetMetricsData = data.into();
                let response = proto::GetMetricsResponse {
                    correlation_id,
                    result: Some(proto::get_metrics_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::GetMetricsResponse {
                    correlation_id,
                    result: Some(proto::get_metrics_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Get consumer lag
    async fn get_consumer_lag(
        &self,
        request: Request<proto::GetConsumerLagRequest>,
    ) -> Result<Response<proto::GetConsumerLagResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();

        // Convert proto → domain
        let domain_req: GetConsumerLagRequest = proto_req.into();

        match self.service.get_consumer_lag(domain_req).await {
            Ok(data) => {
                let proto_data: proto::GetConsumerLagData = data.into();
                let response = proto::GetConsumerLagResponse {
                    correlation_id,
                    result: Some(proto::get_consumer_lag_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::GetConsumerLagResponse {
                    correlation_id,
                    result: Some(proto::get_consumer_lag_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Get topic metrics
    async fn get_topic_metrics(
        &self,
        request: Request<proto::GetTopicMetricsRequest>,
    ) -> Result<Response<proto::GetTopicMetricsResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();

        // Convert proto → domain
        let domain_req: GetTopicMetricsRequest = proto_req.into();

        match self.service.get_topic_metrics(domain_req).await {
            Ok(data) => {
                let proto_data: proto::GetTopicMetricsData = data.into();
                let response = proto::GetTopicMetricsResponse {
                    correlation_id,
                    result: Some(proto::get_topic_metrics_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::GetTopicMetricsResponse {
                    correlation_id,
                    result: Some(proto::get_topic_metrics_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }
}
