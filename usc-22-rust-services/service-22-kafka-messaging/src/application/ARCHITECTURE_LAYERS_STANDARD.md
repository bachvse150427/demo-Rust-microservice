# 4-Layer Architecture Standard

> **Purpose**: Import rules for Handler, Business, Models, Repository layers
> **Pattern**: Clean Architecture + Hexagonal Architecture + Porto Pattern

---

## 🎯 4 Layers Overview

```
Handler (Presentation)    → Proto ↔ Domain conversion
    ↓
Business (Application)    → Domain logic, validation, metrics
    ↓
Models (Domain)          → Domain types, validation methods
    ↓
Repository (Data Access) → Database operations, Row → Domain
```

**Dependency Rule**: Outer layers depend on inner, NEVER reverse.

---

## Layer 1: HANDLER (Proto ↔ Domain)

**Location**: `src/application/handlers/{module}/handler.rs`

**Responsibilities**:
1. Implement gRPC service trait
2. Convert proto Request → domain Request
3. Call business service
4. Convert domain Data → proto Data
5. Return proto Response

**Imports**:
```rust
use crate::application::{
    business::{Module}Service,
    models::{module}::*,
};
use crate::generated::usc::kafka::v1 as proto;
use crate::infrastructure::{Error, ErrorCode};
```

**Pattern**:
```rust
async fn create_topic(
    &self,
    request: Request<proto::CreateTopicRequest>,
) -> Result<Response<proto::CreateTopicResponse>, Status> {
    let proto_req = request.into_inner();
    
    // Convert proto → domain
    let domain_req: CreateTopicRequest = proto_req.into();
    
    // Call business
    let domain_data = self.service.create_topic(domain_req).await?;
    
    // Convert domain → proto
    let proto_data: proto::CreateTopicData = domain_data.into();
    
    Ok(Response::new(proto::CreateTopicResponse {
        data: Some(proto_data),
        error: None,
    }))
}
```

**Why import both proto and domain?**
- Proto: Implement gRPC trait (receive/return proto types)
- Domain: Convert proto ↔ domain (business uses domain, NOT proto)

---

## Layer 2: BUSINESS (Domain Logic)

**Location**: `src/application/business/{module}/service.rs`

**Responsibilities**:
1. Validate domain Request
2. Log with structured logging
3. Call repository
4. Record metrics
5. Return domain Data

**Imports**:
```rust
use crate::application::{
    models::{module}::*,
    repository::{Module}Repository,
};
use crate::infrastructure::{MetricsRegistry, Result};
```

**Pattern**:
```rust
pub async fn create_topic(
    &self,
    request: CreateTopicRequest,  // Domain (NOT proto)
) -> Result<CreateTopicData, Error> {
    // 1. Validate
    request.validate()?;
    
    // 2. Log
    tracing::info!(topic_name = %request.topic_name, "Creating topic");
    
    // 3. Call repository
    let topic = self.repository.create_topic(&request).await?;
    
    // 4. Metrics
    self.metrics.increment_counter("topics_created");
    
    // 5. Return domain Data
    Ok(CreateTopicData { topic_info: Some(topic) })
}
```

**Critical**: Business **NEVER** imports proto (proto-agnostic).

---

## Layer 3: MODELS (Domain Types)

**Location**: `src/application/models/{module}/models.rs`

**Responsibilities**:
1. Define domain Request types (match proto EXACTLY)
2. Define domain Data types (business output)
3. Define domain Model types (entities)
4. Implement validation methods

**Imports**:
```rust
use crate::infrastructure::{Error, ErrorCode, Result};
use prost_types::Timestamp;
use std::collections::HashMap;
```

**Pattern**:
```rust
// Request type (matches proto EXACTLY)
pub struct CreateTopicRequest {
    pub topic_name: String,
    pub partitions: i32,
    pub configs: HashMap<String, String>,
}

impl CreateTopicRequest {
    pub fn validate(&self) -> Result<()> {
        if self.topic_name.is_empty() {
            return Err(Error::invalid_input("topic_name required"));
        }
        Ok(())
    }
}

// Data type (business output)
pub struct CreateTopicData {
    pub topic_info: Option<TopicInfo>,
}

// Model type (entity, matches proto EXACTLY)
pub struct TopicInfo {
    pub topic_id: Vec<u8>,
    pub topic_name: String,
    pub partitions: i32,
    pub configs: HashMap<String, String>,
    pub created_at: Option<Timestamp>,
}
```

**Critical**: Models **NEVER** imports proto (domain independent).

---

## Layer 4: REPOSITORY (Data Access)

**Location**: `src/application/repository/{module}/repository.rs`

**Responsibilities**:
1. Receive domain Request (NOT proto)
2. Execute database operations
3. Convert Row → domain Model
4. Return domain Model

**Imports**:
```rust
use crate::application::models::{module}::*;
use crate::application::repository::{
    execute_read, execute_write, prepare_statement,
};
use crate::generated::usc::kafka::v1 as proto;  // ONLY for serialization
use crate::infrastructure::{Error, Result, ScyllaDBPool};
```

**Pattern**:
```rust
pub async fn create_topic(
    &self,
    request: &CreateTopicRequest,  // Domain (NOT proto)
) -> Result<TopicInfo> {
    // Serialize domain → proto bytes (for ScyllaDB storage)
    let configs_proto = proto::TopicConfigs {
        configs: request.configs.clone(),
    };
    let configs_bytes = encode_protobuf(&configs_proto)?;
    
    // Store in database
    let session = self.db.session();
    execute_write(session, &prepared, (&request.topic_name, configs_bytes)).await?;
    
    // Return domain Model
    Ok(TopicInfo { ... })
}
```

**Why import proto?**
- Serialize domain data → protobuf bytes → store in ScyllaDB
- Deserialize protobuf bytes → domain data
- **NOT** for business logic (only serialization)

---

## ✅ Import Checklist

### Handler Layer
- [ ] `use crate::application::models::{module}::*;`
- [ ] `use crate::generated::usc::kafka::v1 as proto;`
- [ ] `use crate::infrastructure::{Error, ErrorCode};`

### Business Layer
- [ ] `use crate::application::models::{module}::*;`
- [ ] `use crate::application::repository::{Module}Repository;`
- [ ] `use crate::infrastructure::{MetricsRegistry, Result};`
- [ ] **DOES NOT** import proto

### Models Layer
- [ ] `use crate::infrastructure::{Error, ErrorCode, Result};`
- [ ] `use prost_types::Timestamp;`
- [ ] `use std::collections::HashMap;`
- [ ] **DOES NOT** import proto

### Repository Layer
- [ ] `use crate::application::models::{module}::*;`
- [ ] `use crate::application::repository::{helpers};` (if ScyllaDB)
- [ ] `use crate::generated::usc::kafka::v1 as proto;` (ONLY if serialization)
- [ ] `use crate::infrastructure::{Error, Result, ScyllaDBPool};`

---

## 🎯 Key Principles

1. **Dependency Direction**: Outer → Inner (NEVER reverse)
2. **Proto = DTO**: Communication only (Presentation layer)
3. **Domain = Business**: Core logic (Application layer)
4. **Separation**: Proto separated from domain (Clean Architecture)
5. **Conversion**: Handler converts proto ↔ domain

---

## 📚 References

- **Clean Architecture**: Robert C. Martin
- **Hexagonal Architecture**: Alistair Cockburn
- **Porto Pattern**: Mahmoud Zalt
- **gRPC Best Practices**: Google
- **Research**: `HANDLER_PROTO_DOMAIN_RESEARCH.md`

---

**Last Updated**: 2026-01-03
**Lines**: ~250 (concise, focused)
