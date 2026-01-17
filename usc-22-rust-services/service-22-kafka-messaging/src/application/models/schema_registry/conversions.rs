//! Schema Registry Conversions
//!
//! Proto ↔ Domain conversions using direct assignment ONLY (NO logic).

use super::models::*;
use crate::generated::usc::kafka::v1 as proto;

// ============================================================================
// Request: Proto → Domain Conversions (Direct Assignment ONLY)
// ============================================================================

impl From<proto::RegisterSchemaRequest> for RegisterSchemaRequest {
    fn from(proto: proto::RegisterSchemaRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            subject: proto.subject,
            schema: proto.schema,
            schema_type: proto.schema_type,
            references: proto.references,
            description: proto.description,
            owner_service: proto.owner_service,
            metadata: proto.metadata,
            compatibility_level: proto.compatibility_level,
            schema_uuid: proto.schema_uuid,
            user_id: proto.user_id,
        }
    }
}

impl From<proto::GetSchemaRequest> for GetSchemaRequest {
    fn from(proto: proto::GetSchemaRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            subject: proto.subject,
            version: proto.version,
            schema_id: proto.schema_id,
            include_metadata: proto.include_metadata,
        }
    }
}

impl From<proto::ListSchemasRequest> for ListSchemasRequest {
    fn from(proto: proto::ListSchemasRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            pattern: proto.pattern,
            owner_service: proto.owner_service,
            schema_type: proto.schema_type,
            include_deleted: proto.include_deleted,
        }
    }
}

impl From<proto::DeleteSchemaRequest> for DeleteSchemaRequest {
    fn from(proto: proto::DeleteSchemaRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            subject: proto.subject,
            version: proto.version,
            permanent: proto.permanent,
            reason: proto.reason,
            user_id: proto.user_id,
        }
    }
}

impl From<proto::CheckSchemaCompatibilityRequest> for CheckSchemaCompatibilityRequest {
    fn from(proto: proto::CheckSchemaCompatibilityRequest) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            subject: proto.subject,
            schema: proto.schema,
            schema_type: proto.schema_type,
            references: proto.references,
            compatibility_level: proto.compatibility_level,
        }
    }
}

// ============================================================================
// Domain Models: Proto ↔ Domain Conversions (Direct Assignment ONLY)
// ============================================================================

impl From<proto::SchemaInfo> for SchemaInfo {
    fn from(proto: proto::SchemaInfo) -> Self {
        Self {
            schema_id: proto.schema_id,
            subject: proto.subject,
            version: proto.version,
            schema: proto.schema,
            schema_type: proto.schema_type,
            references: proto.references,
            description: proto.description,
            owner_service: proto.owner_service,
            metadata: proto.metadata,
            compatibility_level: proto.compatibility_level,
            status: proto.status,
            created_at: proto.created_at,
            updated_at: proto.updated_at,
            schema_uuid: proto.schema_uuid,
        }
    }
}

impl From<SchemaInfo> for proto::SchemaInfo {
    fn from(domain: SchemaInfo) -> Self {
        Self {
            schema_id: domain.schema_id,
            subject: domain.subject,
            version: domain.version,
            schema: domain.schema,
            schema_type: domain.schema_type,
            references: domain.references,
            description: domain.description,
            owner_service: domain.owner_service,
            metadata: domain.metadata,
            compatibility_level: domain.compatibility_level,
            status: domain.status,
            created_at: domain.created_at,
            updated_at: domain.updated_at,
            schema_uuid: domain.schema_uuid,
        }
    }
}

// ============================================================================
// Data → Proto Conversions (Direct Assignment ONLY)
// ============================================================================

impl From<RegisterSchemaData> for proto::RegisterSchemaData {
    fn from(domain: RegisterSchemaData) -> Self {
        Self {
            schema_id: domain.schema_id,
            version: domain.version,
            schema_uuid: domain.schema_uuid,
            registered_at: domain.registered_at,
            schema_info: domain.schema_info.map(Into::into),
        }
    }
}

impl From<GetSchemaData> for proto::GetSchemaData {
    fn from(domain: GetSchemaData) -> Self {
        Self {
            schema_info: domain.schema_info.map(Into::into),
            schema: domain.schema,
            version: domain.version,
            schema_id: domain.schema_id,
            schema_type: domain.schema_type,
            references: domain.references,
            metadata: domain.metadata,
            created_at: domain.created_at,
            schema_uuid: domain.schema_uuid,
        }
    }
}

impl From<ListSchemasData> for proto::ListSchemasData {
    fn from(domain: ListSchemasData) -> Self {
        Self {
            schemas: domain.schemas.into_iter().map(Into::into).collect(),
            total_count: domain.total_count,
        }
    }
}

impl From<DeleteSchemaData> for proto::DeleteSchemaData {
    fn from(domain: DeleteSchemaData) -> Self {
        Self {
            success: domain.success,
            deleted_at: domain.deleted_at,
        }
    }
}

impl From<CheckSchemaCompatibilityData> for proto::CheckSchemaCompatibilityData {
    fn from(domain: CheckSchemaCompatibilityData) -> Self {
        Self {
            compatible: domain.compatible,
            errors: domain.errors,
            compatibility_level: domain.compatibility_level,
        }
    }
}

// ============================================================================
// New Types Conversions (Added for repository usage)
// ============================================================================

impl From<proto::SchemaReferences> for SchemaReferences {
    fn from(proto: proto::SchemaReferences) -> Self {
        Self {
            references: proto.references,
        }
    }
}

impl From<SchemaReferences> for proto::SchemaReferences {
    fn from(domain: SchemaReferences) -> Self {
        Self {
            references: domain.references,
        }
    }
}

impl From<proto::SchemaMetadata> for SchemaMetadata {
    fn from(proto: proto::SchemaMetadata) -> Self {
        Self {
            metadata: proto.metadata,
        }
    }
}

impl From<SchemaMetadata> for proto::SchemaMetadata {
    fn from(domain: SchemaMetadata) -> Self {
        Self {
            metadata: domain.metadata,
        }
    }
}
