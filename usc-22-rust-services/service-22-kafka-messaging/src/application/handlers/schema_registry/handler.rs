//! Schema Registry Handler
//!
//! gRPC service implementation with Proto ↔ Domain conversion.

// External crates
use std::sync::Arc;
use tonic::{Request, Response, Status};

// Crate modules
use crate::application::{
    business::SchemaRegistryService as BusinessService, models::schema_registry::*,
};
use crate::generated::usc::common::v1 as common_proto;
use crate::generated::usc::kafka::v1 as proto;
use crate::generated::usc::kafka::v1::schema_registry_service_server::SchemaRegistryService;
use crate::infrastructure::{dt_to_ts, Error, ErrorCode};

/// Schema Registry Handler - Implements gRPC SchemaRegistryService trait
#[derive(Clone)]
pub struct SchemaRegistryHandler {
    service: Arc<BusinessService>,
}

impl SchemaRegistryHandler {
    /// Create new schema registry handler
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
impl SchemaRegistryService for SchemaRegistryHandler {
    /// Register schema
    async fn register_schema(
        &self,
        request: Request<proto::RegisterSchemaRequest>,
    ) -> Result<Response<proto::RegisterSchemaResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: RegisterSchemaRequest = proto_req.into();

        match self.service.register_schema(domain_req).await {
            Ok(data) => {
                let proto_data: proto::RegisterSchemaData = data.into();
                let response = proto::RegisterSchemaResponse {
                    correlation_id,
                    result: Some(proto::register_schema_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::RegisterSchemaResponse {
                    correlation_id,
                    result: Some(proto::register_schema_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Get schema
    async fn get_schema(
        &self,
        request: Request<proto::GetSchemaRequest>,
    ) -> Result<Response<proto::GetSchemaResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: GetSchemaRequest = proto_req.into();

        match self.service.get_schema(domain_req).await {
            Ok(data) => {
                let proto_data: proto::GetSchemaData = data.into();
                let response = proto::GetSchemaResponse {
                    correlation_id,
                    result: Some(proto::get_schema_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::GetSchemaResponse {
                    correlation_id,
                    result: Some(proto::get_schema_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// List schemas
    async fn list_schemas(
        &self,
        request: Request<proto::ListSchemasRequest>,
    ) -> Result<Response<proto::ListSchemasResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: ListSchemasRequest = proto_req.into();

        match self.service.list_schemas(domain_req).await {
            Ok(data) => {
                let proto_data: proto::ListSchemasData = data.into();
                let response = proto::ListSchemasResponse {
                    correlation_id,
                    result: Some(proto::list_schemas_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::ListSchemasResponse {
                    correlation_id,
                    result: Some(proto::list_schemas_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Delete schema
    async fn delete_schema(
        &self,
        request: Request<proto::DeleteSchemaRequest>,
    ) -> Result<Response<proto::DeleteSchemaResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: DeleteSchemaRequest = proto_req.into();

        match self.service.delete_schema(domain_req).await {
            Ok(data) => {
                let proto_data: proto::DeleteSchemaData = data.into();
                let response = proto::DeleteSchemaResponse {
                    correlation_id,
                    result: Some(proto::delete_schema_response::Result::Data(proto_data)),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::DeleteSchemaResponse {
                    correlation_id,
                    result: Some(proto::delete_schema_response::Result::Error(proto_error)),
                };
                Ok(Response::new(response))
            }
        }
    }

    /// Check schema compatibility
    async fn check_schema_compatibility(
        &self,
        request: Request<proto::CheckSchemaCompatibilityRequest>,
    ) -> Result<Response<proto::CheckSchemaCompatibilityResponse>, Status> {
        let proto_req = request.into_inner();
        let correlation_id = proto_req.correlation_id.clone();
        let domain_req: CheckSchemaCompatibilityRequest = proto_req.into();

        match self.service.check_compatibility(domain_req).await {
            Ok(data) => {
                let proto_data: proto::CheckSchemaCompatibilityData = data.into();
                let response = proto::CheckSchemaCompatibilityResponse {
                    correlation_id,
                    result: Some(proto::check_schema_compatibility_response::Result::Data(
                        proto_data,
                    )),
                };
                Ok(Response::new(response))
            }
            Err(e) => {
                let proto_error = Self::error_to_proto(e);
                let response = proto::CheckSchemaCompatibilityResponse {
                    correlation_id,
                    result: Some(proto::check_schema_compatibility_response::Result::Error(
                        proto_error,
                    )),
                };
                Ok(Response::new(response))
            }
        }
    }
}
