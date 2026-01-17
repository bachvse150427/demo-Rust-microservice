# 📋 Models trong Application Layer Architecture

## 🎯 Vị trí của Models trong Flow

**Models KHÔNG phải là một layer riêng**, mà là **shared domain entities** được sử dụng bởi cả Business và Repository layers.

## 📊 Data Flow với Models

```tex
┌─────────────────────────────────────────────────────────────┐
│                    API Layer (gRPC)                          │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  api/grpc/handlers/mod.rs                            │  │
│  │  - Nhận ProtoRequest từ gRPC                        │  │
│  │  - Convert ProtoRequest → Domain Model            │  │
│  │    (sử dụng application/models)                    │  │
│  └──────────────────────────────────────────────────────┘  │
└───────────────────────────┬─────────────────────────────────┘
                            │
                            │ Domain Models (application/models)
                            │ - RegisterSchemaReques
                            │ - CreateTopicReques
                            │ - PublishMessageReques
                            │ - etc.
                            │
┌───────────────────────────▼─────────────────────────────────┐
│              Application Layer                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  application/handlers/{domain}/handler.rs            │  │
│  │  - Pure delegation                                  │  │
│  │  - Nhận Domain Model từ API layer                   │  │
│  │  - Pass Domain Model → Business Service              │  │
│  └─────────────────────────┬────────────────────────────┘  │
│                            │                                │
│                            │ Domain Models (application/models)
│                            │ - RegisterSchemaReques
│                            │ - CreateTopicReques
│                            │
│  ┌─────────────────────────▼────────────────────────────┐  │
│  │  application/business/{domain}/service.rs            │  │
│  │  - Business logic & validation                       │  │
│  │  - Sử dụng Domain Models                            │  │
│  │  - Logging với correlation ID                       │  │
│  │  - Metrics tracking                                 │  │
│  │  - Pass Domain Model → Repository                   │  │
│  └─────────────────────────┬────────────────────────────┘  │
│                            │                                │
│                            │ Domain Models (application/models)
│                            │ - RegisterSchemaReques
│                            │ - SchemaInfo
│                            │
│  ┌─────────────────────────▼────────────────────────────┐  │
│  │  application/repository/{domain}/repository.rs       │  │
│  │  - Data access                                       │  │
│  │  - Nhận Domain Model từ Business                    │  │
│  │  - Convert Domain Model → DB Row                     │  │
│  │  - Query database                                    │  │
│  │  - Convert DB Row → Domain Model                     │  │
│  │  - Return Domain Model → Business                    │  │
│  └─────────────────────────┬────────────────────────────┘  │
│                            │                                │
│                            │ Domain Models (application/models)
│                            │ - SchemaInfo
│                            │ - TopicInfo
│                            │
┌───────────────────────────▼─────────────────────────────────┐
│              Infrastructure Layer                           │
│  - Database (ScyllaDB via scylla-driver)                          │
│  - Cache (Redis via redis-rs)                             │
│  - Kafka (rdkafka)                                         │
│  - Schema Registry (schema-registry-client)                │
└─────────────────────────────────────────────────────────────┘
```

## 🔄 Models được sử dụng ở đâu?

### 1. **API Layer → Handlers**

```rus
// api/grpc/handlers/mod.rs
let proto_request: ProtoRegisterSchemaRequest = request.into_inner();
let domain_request: RegisterSchemaRequest = proto_request.into(); // ← Models
```

### 2. **Handlers → Business Services**

```rus
// application/handlers/schema_registry/handler.rs
pub async fn register_schema(
    &self,
    request: RegisterSchemaRequest, // ← Domain Model
) -> Result<RegisterSchemaResponse> {
    self.service.register_schema(request).await // ← Pass Domain Model
}
```

### 3. **Business Services → Repositories**

```rus
// application/business/schema_registry/service.rs
pub async fn register_schema(
    &self,
    request: RegisterSchemaRequest, // ← Domain Model
) -> Result<RegisterSchemaResponse> {
    // Business validation
    request.validate()?; // ← Models có validation

    // Pass Domain Model to Repository
    let (schema_id, version) = self.repository.register_schema(&request).await?;
    // ...
}
```

### 4. **Repositories → Database**

```rus
// application/repository/schema_registry/repository.rs
pub async fn register_schema(
    &self,
    request: &RegisterSchemaRequest, // ← Domain Model
) -> Result<(i32, i32)> {
    // Convert Domain Model → DB operations
    scylla-driver::query!(
        "INSERT INTO schema_registry (subject, schema, ...) VALUES ($1, $2, ...)",
        request.subject, // ← Từ Domain Model
        request.schema,
    )
    .execute(self.db.pool())
    .await?;

    // Convert DB Row → Domain Model
    let row = scylla-driver::query_as!(SchemaInfoRow, "...").fetch_one(...).await?;
    Ok(SchemaInfo::from(row)) // ← Return Domain Model
}
```

### 5. **Repositories → Business Services**

```rus
// Repository returns Domain Model
let schema_info: SchemaInfo = self.repository.get_schema(&request).await?;
// Business Service nhận Domain Model và transform nếu cần
```

### 6. **Business Services → Handlers**

```rus
// Business Service returns Domain Model
Ok(RegisterSchemaResponse { // ← Domain Model
    success: true,
    schema_id,
    version,
    // ...
})
```

### 7. **Handlers → API Layer**

```rus
// application/handlers/schema_registry/handler.rs
let domain_response: RegisterSchemaResponse = self.service.register_schema(request).await?;
// Convert Domain Model → ProtoResponse (trong API layer)
let proto_response: ProtoRegisterSchemaResponse = domain_response.into();
```

## 📝 Models Responsibilities

### **Domain Entities**

- Core business objects (SchemaInfo, TopicInfo, ConsumedMessage, etc.)
- Immutable domain entities
- Business rules validation

### **DTOs (Data Transfer Objects)**

- Request/Response objects (RegisterSchemaRequest, CreateTopicRequest, etc.)
- Used for API communication
- Validation logic

### **Value Objects**

- Immutable value objects
- No identity (e.g., TopicPartition, BatchResult)

### **Conversions**

- **Proto ↔ Domain**: `impl From<ProtoRequest> for DomainRequest`
- **DB Row ↔ Domain**: `impl From<DBRow> for DomainModel`
- **Domain → Proto**: `impl From<DomainResponse> for ProtoResponse`

## 🎯 Key Points

1. **Models KHÔNG phải layer riêng** - chúng là shared entities
1. **Models được sử dụng ở mọi layer** - API, Handlers, Business, Repository
1. **Models chứa validation logic** - `impl Request { pub fn validate(&self) -> Result<()> }`
1. **Models có conversions** - Proto ↔ Domain, DB Row ↔ Domain
1. **Models là single source of truth** - Domain entities được shared giữa Business và Repository

## 📂 Cấu trúc Models trong Service-22

```tex
application/models/
├── mod.rs
├── schema_registry/
│   ├── mod.rs
│   └── models.rs          # SchemaInfo, RegisterSchemaRequest, etc.
├── topic_management/
│   ├── mod.rs
│   └── models.rs          # TopicInfo, CreateTopicRequest, etc.
├── message_publishing/
│   ├── mod.rs
│   └── models.rs          # PublishMessageRequest, BatchMessage, etc.
├── message_consumption/
│   ├── mod.rs
│   └── models.rs          # SubscribeRequest, ConsumedMessage, etc.
├── stream_processing/
│   ├── mod.rs
│   └── models.rs          # StreamProcessorInfo, CreateStreamProcessorRequest, etc.
├── monitoring/
│   ├── mod.rs
│   └── models.rs          # ClusterMetrics, GetMetricsRequest, etc.
└── consumer_group_management/
    ├── mod.rs
    └── models.rs          # ConsumerGroupInfo, CreateConsumerGroupRequest, etc.
```

## ✅ Models đã được implemen

Tất cả 7 modules models đã được tạo với:

- ✅ Domain entities (SchemaInfo, TopicInfo, etc.)
- ✅ Request/Response DTOs
- ✅ Validation methods (`validate()`)
- ✅ Proper types (DateTime<Utc>, HashMap, Vec, Option, etc.)

## 🔄 Flow Example: Register Schema

```tex
1. gRPC Client → ProtoRegisterSchemaReques
   ↓
2. API Layer → Convert Proto → RegisterSchemaRequest (Domain Model)
   ↓
3. Handler → Pass RegisterSchemaRequest → Business Service
   ↓
4. Business Service → Validate RegisterSchemaRequest.validate()
   ↓
5. Business Service → Pass RegisterSchemaRequest → Repository
   ↓
6. Repository → Convert RegisterSchemaRequest → SQL INSERT
   ↓
7. Repository → Convert DB Row → SchemaInfo (Domain Model)
   ↓
8. Repository → Return SchemaInfo → Business Service
   ↓
9. Business Service → Transform SchemaInfo → RegisterSchemaResponse
   ↓
10. Business Service → Return RegisterSchemaResponse → Handler
   ↓
11. Handler → Pass RegisterSchemaResponse → API Layer
   ↓
12. API Layer → Convert RegisterSchemaResponse → ProtoRegisterSchemaResponse
   ↓
13. gRPC Client ← ProtoRegisterSchemaResponse
```

**Models được sử dụng ở bước 2, 3, 4, 5, 7, 9, 10, 11, 12** - không phải là layer riêng!
