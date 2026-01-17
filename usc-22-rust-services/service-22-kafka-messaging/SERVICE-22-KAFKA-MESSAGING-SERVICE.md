# 📡 **SERVICE-22 KAFKA MESSAGING - DOCUMENTATION**

## 📋 **SERVICE OVERVIEW**

**Kafka Messaging Service** - Enterprise-grade event streaming và message processing service cho USC Social Media Platform. Provides reliable, scalable, và high-performance messaging infrastructure cho all 23 microservices với real-time event processing, message queuing, và stream analytics capabilities.

### **Core Responsibilities**

- ✅ **Event Streaming**: Centralized event streaming cho all services
- ✅ **Message Queue**: Reliable message delivery + processing
- ✅ **Real-time Pipeline**: Stream processing cho analytics + monitoring
- ✅ **Service Communication**: Asynchronous inter-service communication
- ✅ **Event Sourcing**: Event store cho audit trails + state reconstruction
- ✅ **Dead Letter Queue**: Failed message handling + retry logic
- ✅ **Topic Management**: Dynamic topic creation + partitioning
- ✅ **Performance Monitoring**: Comprehensive metrics + health monitoring

## 🏗️ **ARCHITECTURE DESIGN**

### **Technology Stack (Rust Implementation)**

- **Language**: Rust (latest stable, edition 2021)
- **Framework**: rdkafka (Apache Kafka), Confluent Platform
- **Kafka Mode**: **KRaft (Kafka Raft)** - Modern consensus protocol, không cần ZooKeeper
- **Communication**: gRPC + Protocol Buffers
- **Shared Library**: `usc-platform/shared` (Rust crate)
- **Database**: scylla-driver (ScyllaDB metadata), redis-rs (caching), clickhouse-rs (analytics)
- **Stream Processing**: rdkafka + custom stream processing (thay vì Kafka Streams/Apache Flink - Java/Scala tools)
- **Schema Registry**: schema-registry-client hoặc schema-registry-converter (Confluent Schema Registry Rust clients)
- **Monitoring**: prometheus, grafana, jaeger tracing
- **Security**: SASL/SSL authentication, RBAC authorization
- **Deployment**: Kubernetes, Helm charts, auto-scaling

### **USC-Specific Features**

- **USC Events**: USC transaction + reward event streaming
- **Social Events**: Social activity + engagement events
- **Commerce Events**: E-commerce + NFT transaction events
- **Analytics Events**: Platform analytics + metrics streaming

## 📁 **PROJECT STRUCTURE**

```tex
service-22-kafka-messaging/
├── Cargo.toml
├── build.rs
├── README.md
├── SERVICE-22-KAFKA-MESSAGING-SERVICE.md  # This file
├── Dockerfile
├── src/
│   ├── cmd/
│   │   └── main.rs                        # Application entry poin
│   ├── lib.rs                             # Library roo
│   ├── api/
│   │   ├── mod.rs
│   │   └── grpc/
│   │       ├── mod.rs
│   │       ├── server.rs                 # gRPC server setup
│   │       ├── interceptors.rs           # gRPC interceptors
│   │       └── handlers/
│   │           └── mod.rs                # gRPC handlers
│   ├── application/
│   │   ├── mod.rs
│   │   ├── app.rs                        # Application setup
│   │   ├── container.rs                 # Dependency injection
│   │   ├── business/
│   │   │   └── mod.rs                   # Business logic
│   │   ├── handlers/
│   │   │   └── mod.rs                   # Request handlers
│   │   ├── models/
│   │   │   └── mod.rs                   # Domain models
│   │   └── repository/
│   │       └── mod.rs                   # Repository pattern
│   ├── infrastructure/
│   │   ├── mod.rs
│   │   ├── config/                       # Configuration managemen
│   │   ├── database/                     # ScyllaDB connection
│   │   ├── cache/                        # Redis cache
│   │   ├── kafka/                        # rdkafka integration
│   │   ├── kraft/                        # KRaft mode (Kafka Raft consensus)
│   │   ├── clients/                      # External service clients (Schema Registry)
│   │   ├── auth/                         # Authentication utilities
│   │   ├── security/                     # Security utilities (SASL/SSL)
│   │   ├── health/                       # Health checks
│   │   ├── metrics/                      # Prometheus metrics
│   │   ├── middleware/                   # Middleware
│   │   ├── utils/                        # Utility functions
│   │   ├── validation/                   # Input validation
│   │   ├── errors/                       # Error handling
│   │   └── constants/                     # Constants
│   └── generated/
│       └── kafka.v1.rs                   # Generated gRPC code
├── proto/                                 # Protocol Buffer definitions
│   ├── consumer_group_management.proto
│   ├── message_consumption.proto
│   ├── message_publishing.proto
│   ├── monitoring.proto
│   ├── schema_registry.proto
│   ├── stream_processing.proto
│   └── topic_management.proto
├── configs/
│   └── config.toml                        # Configuration
├── migrations/
│   └── scylladb/                          # ScyllaDB migrations (CQL)
└── tests/
    ├── unit/
    └── integration/
```

## 🚀 **IMPLEMENTATION CHECKLIST**

### **Required Features**

- ✅ **Event Streaming**: Centralized event streaming infrastructure
- ✅ **KRaft Mode**: Kafka Raft consensus (Kafka 3.7+), không cần ZooKeeper
- ✅ **Message Queue**: Reliable message delivery + processing
- ✅ **Real-time Pipeline**: Stream processing + analytics
- ✅ **Service Communication**: Asynchronous inter-service communication
- ✅ **Event Sourcing**: Event store + audit trails
- ✅ **Dead Letter Queue**: Failed message handling + retry
- ✅ **Topic Management**: Dynamic topic creation + partitioning
- ✅ **Performance Monitoring**: Metrics + health monitoring

### **Performance Metrics**

- ✅ **Message Throughput**: >100K messages/second
- ✅ **Latency**: <50ms message processing (network-dependent)
- ✅ **Availability**: >99.9% uptime
- ✅ **Schema Registry**: <1s schema validation
- ✅ **Monitoring**: Real-time metrics + alerting

## 🔗 **DEPENDENCIES**

### **External Services**

- All 24 services: Event producers và consumers

### **Infrastructure**

- ScyllaDB: Metadata
- Redis: Caching
- ClickHouse: Analytics
- Kafka: KRaft mode (no ZooKeeper)

## 🔧 **DEPLOYMENT & OPERATIONS**

### **Port Configuration**
- **gRPC API**: Port 8022 (primary service interface)
- **Metrics**: Port 9022 (Prometheus metrics)
- **Docker Service**: service-22-kafka-messaging
- **Health Check**: `grpcurl -plaintext localhost:8022 grpc.health.v1.Health/Check`

### **Docker Configuration**

```yaml
# From k8s/docker/docker-compose.yml (Production Configuration)
service-22-kafka-messaging:
  build:
    context: ../../
    dockerfile: usc-22-rust-services/service-22-kafka-messaging/Dockerfile
    args:
      SCYLLADB_NODES: scylladb-node1:9042
  container_name: usc-kafka-messaging-rust
  ports:
    - "8022:8022"   # Main service port
    - "9022:9022"   # Metrics endpoint
  environment:
    - RUST_LOG=info
    - CONFIG_PATH=/app/configs/config.toml
    - TOKEN_SECRET=default-token-secret-min-32-chars-required-for-kafka-service
    - SCYLLADB_HOST=scylladb-node1
    - SCYLLADB_PORT=9042
    - SCYLLADB_HOSTS=scylladb-node1:9042,scylladb-node2:9042
    - SCYLLADB_KEYSPACE=kafka_db  # Service-22 uses separate keyspace
    - REDIS_HOST=redis
    - REDIS_PORT=6379
    - REDIS_PASSWORD=${REDIS_PASSWORD:-usc-platform-redis-secret-2025-11-30}
    - CLICKHOUSE_HOST=clickhouse
    - CLICKHOUSE_PORT=9000
    - KAFKA_BROKERS=kafka:9092
    - SCHEMA_REGISTRY_URL=http://schema-registry:8081  # Schema Registry service URL
    - SKIP_DB_INIT=false  # Enable database initialization
  depends_on:
    scylladb-node1:
      condition: service_healthy
    scylladb-node2:
      condition: service_healthy
    redis:
      condition: service_healthy
    clickhouse:
      condition: service_healthy
    kafka:
      condition: service_healthy
    schema-registry:
      condition: service_healthy
  networks:
    - usc-network
  healthcheck:
    test: ["CMD-SHELL", "nc -z localhost 8022 || exit 1"]
    interval: 30s
    timeout: 10s
    retries: 3
    start_period: 30s  # Allow time for database initialization
  restart: unless-stopped
```

### **Environment Variables**

```bash
# Required (Production Configuration)
TOKEN_SECRET=default-token-secret-min-32-chars-required-for-kafka-service
SCYLLADB_HOST=scylladb-node1
SCYLLADB_PORT=9042
SCYLLADB_HOSTS=scylladb-node1:9042,scylladb-node2:9042
SCYLLADB_KEYSPACE=kafka_db
REDIS_HOST=redis
REDIS_PORT=6379
REDIS_PASSWORD=usc-platform-redis-secret-2025-11-30
CLICKHOUSE_HOST=clickhouse
CLICKHOUSE_PORT=9000
KAFKA_BROKERS=kafka:9092
SCHEMA_REGISTRY_URL=http://schema-registry:8081

# Application Configuration
RUST_LOG=info
CONFIG_PATH=/app/configs/config.toml
SKIP_DB_INIT=false

# Kafka Configuration (Production Tuned)
KAFKA_CLIENT_ID=service-22-kafka-messaging
KAFKA_GROUP_ID=usc-platform-services
KAFKA_AUTO_OFFSET_RESET=earliest
KAFKA_ENABLE_AUTO_COMMIT=false

# Performance Tuning (Production Values)
KAFKA_BATCH_SIZE=16384
KAFKA_LINGER_MS=5
KAFKA_BUFFER_MEMORY=33554432
KAFKA_MAX_REQUEST_SIZE=1048576
```

### **KRaft Mode Configuration**

```yaml
# Kafka KRaft mode (Production Configuration - Apache Kafka 3.7.0)
kafka:
  image: apache/kafka:3.7.0
  container_name: usc-kafka
  ports:
    - "9092:9092"
    - "29092:29092"
  environment:
    KAFKA_NODE_ID: 1
    KAFKA_PROCESS_ROLES: broker,controller
    KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,EXTERNAL://0.0.0.0:29092,CONTROLLER://0.0.0.0:9093
    KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,EXTERNAL://localhost:29092
    KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
    KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT
    KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
    KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
    KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
    KAFKA_AUTO_CREATE_TOPICS_ENABLE: true
    KAFKA_LOG_DIRS: /var/lib/kafka/data
    CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk
    # Performance tuning for high throughput
    KAFKA_MESSAGE_MAX_BYTES: 10485760  # 10MB
    KAFKA_REPLICA_FETCH_MAX_BYTES: 10485760  # 10MB
    KAFKA_SOCKET_REQUEST_MAX_BYTES: 104857600  # 100MB
    KAFKA_NUM_NETWORK_THREADS: 8
    KAFKA_NUM_IO_THREADS: 8
    KAFKA_SOCKET_SEND_BUFFER_BYTES: 102400  # 100KB
    KAFKA_SOCKET_RECEIVE_BUFFER_BYTES: 102400  # 100KB
    KAFKA_LOG_FLUSH_INTERVAL_MESSAGES: 10000
    KAFKA_LOG_FLUSH_INTERVAL_MS: 1000
  volumes:
    - kafka_data:/var/lib/kafka/data
  user: "1000:1000"  # Fix permissions
  networks:
    - usc-network
  healthcheck:
    test: ["CMD-SHELL", "nc -z localhost 9092 || exit 1"]
    interval: 30s
    timeout: 10s
    retries: 5
    start_period: 40s
  restart: unless-stopped
```

### **API Specifications**

#### **gRPC Services Available**

```protobuf
// Topic Management
service TopicManagement {
  rpc CreateTopic(CreateTopicRequest) returns (CreateTopicResponse);
  rpc DeleteTopic(DeleteTopicRequest) returns (DeleteTopicResponse);
  rpc ListTopics(ListTopicsRequest) returns (ListTopicsResponse);
  rpc GetTopicMetadata(GetTopicMetadataRequest) returns (GetTopicMetadataResponse);
}

// Message Publishing
service MessagePublishing {
  rpc PublishMessage(PublishMessageRequest) returns (PublishMessageResponse);
  rpc PublishBatch(PublishBatchRequest) returns (PublishBatchResponse);
  rpc PublishStream(stream PublishStreamRequest) returns (stream PublishStreamResponse);
}

// Message Consumption
service MessageConsumption {
  rpc ConsumeMessages(ConsumeMessagesRequest) returns (stream ConsumeMessagesResponse);
  rpc CommitOffset(CommitOffsetRequest) returns (CommitOffsetResponse);
  rpc SeekToOffset(SeekToOffsetRequest) returns (SeekToOffsetResponse);
}

// Consumer Group Management
service ConsumerGroupManagement {
  rpc CreateConsumerGroup(CreateConsumerGroupRequest) returns (CreateConsumerGroupResponse);
  rpc GetConsumerGroupInfo(GetConsumerGroupInfoRequest) returns (GetConsumerGroupInfoResponse);
  rpc ResetConsumerGroup(ResetConsumerGroupRequest) returns (ResetConsumerGroupResponse);
}

// Stream Processing
service StreamProcessing {
  rpc CreateStreamProcessor(CreateStreamProcessorRequest) returns (CreateStreamProcessorResponse);
  rpc StartStreamProcessor(StartStreamProcessorRequest) returns (StartStreamProcessorResponse);
  rpc StopStreamProcessor(StopStreamProcessorRequest) returns (StopStreamProcessorResponse);
}

// Schema Registry
service SchemaRegistry {
  rpc RegisterSchema(RegisterSchemaRequest) returns (RegisterSchemaResponse);
  rpc GetSchema(GetSchemaRequest) returns (GetSchemaResponse);
  rpc ValidateMessage(ValidateMessageRequest) returns (ValidateMessageResponse);
}

// Monitoring
service Monitoring {
  rpc GetTopicMetrics(GetTopicMetricsRequest) returns (GetTopicMetricsResponse);
  rpc GetConsumerLag(GetConsumerLagRequest) returns (GetConsumerLagResponse);
  rpc GetBrokerHealth(GetBrokerHealthRequest) returns (GetBrokerHealthResponse);
}
```

### **USC Platform Event Topics**

```yaml
# Core USC Events
usc.blockchain.transactions:
  partitions: 12
  replication_factor: 1
  retention_ms: 604800000  # 7 days

usc.wallet.balance_updates:
  partitions: 8
  replication_factor: 1
  retention_ms: 2592000000  # 30 days

usc.rewards.distributions:
  partitions: 6
  replication_factor: 1
  retention_ms: 2592000000  # 30 days

# Social Platform Events
usc.social.posts:
  partitions: 10
  replication_factor: 1
  retention_ms: 604800000  # 7 days

usc.social.interactions:
  partitions: 8
  replication_factor: 1
  retention_ms: 259200000  # 3 days

# Commerce Events
usc.commerce.orders:
  partitions: 6
  replication_factor: 1
  retention_ms: 2592000000  # 30 days

usc.commerce.payments:
  partitions: 4
  replication_factor: 1
  retention_ms: 7776000000  # 90 days

# Jobs-Grab Events
usc.jobs.applications:
  partitions: 4
  replication_factor: 1
  retention_ms: 2592000000  # 30 days

# System Events
usc.system.notifications:
  partitions: 6
  replication_factor: 1
  retention_ms: 604800000  # 7 days

usc.system.analytics:
  partitions: 8
  replication_factor: 1
  retention_ms: 604800000  # 7 days
```

### **Service Dependencies & Integration**

```yaml
Optional Dependencies:
  - Service-15 Notification: Event-driven notifications
  - Service-17 Analytics: Real-time analytics streaming
  
Event Producers (All Services):
  - Service-04 Blockchain: Transaction events
  - Service-05 Wallet: Balance update events
  - Service-09 Social: Social activity events
  - Service-10 Rewards: Reward distribution events
  - Service-14 Commerce: Order and payment events
  - Service-23 Jobs-Grab: Job application events
  - Service-24 World: Metaverse events (worlds, avatars, spatial updates)
  
Event Consumers:
  - Service-15 Notification: Notification triggers
  - Service-17 Analytics: Analytics processing
  - Service-19 Recommendation: Recommendation updates
```

### **Performance Tuning and Optimization**

#### **Producer Performance Tuning**

```rust
// High-performance Kafka producer configuration
pub struct OptimizedKafkaProducer {
    producer: FutureProducer,
}

impl OptimizedKafkaProducer {
    pub fn new() -> Result<Self, KafkaError> {
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", "kafka:9092")
            .set("message.timeout.ms", "30000")
            .set("batch.size", "16384")           // 16KB batch size
            .set("linger.ms", "5")                // 5ms linger time
            .set("buffer.memory", "33554432")     // 32MB buffer
            .set("compression.type", "snappy")    // Snappy compression
            .set("max.request.size", "1048576")   // 1MB max request
            .set("acks", "1")                     // Leader acknowledgment
            .set("retries", "3")                  // Retry failed sends
            .set("retry.backoff.ms", "100")       // 100ms retry backoff
            .set("enable.idempotence", "true")    // Idempotent producer
            .create()?;
            
        Ok(Self { producer })
    }
    
    pub async fn send_batch<T>(&self, topic: &str, messages: Vec<T>) -> Result<Vec<DeliveryResult>, KafkaError>
    where
        T: Serialize,
    {
        let mut futures = Vec::new();
        
        for message in messages {
            let payload = serde_json::to_vec(&message)?;
            let record = FutureRecord::to(topic).payload(&payload);
            
            let future = self.producer.send(record, Duration::from_secs(30));
            futures.push(future);
        }
        
        // Wait for all messages to be sent
        let results = futures::future::join_all(futures).await;
        Ok(results)
    }
}
```

#### **Consumer Performance Tuning**

```rust
// High-performance Kafka consumer configuration
pub struct OptimizedKafkaConsumer {
    consumer: StreamConsumer,
}

impl OptimizedKafkaConsumer {
    pub fn new(group_id: &str, topics: Vec<&str>) -> Result<Self, KafkaError> {
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", "kafka:9092")
            .set("group.id", group_id)
            .set("enable.auto.commit", "false")        // Manual commit for reliability
            .set("auto.offset.reset", "earliest")      // Start from earliest
            .set("fetch.min.bytes", "1024")            // 1KB minimum fetch
            .set("fetch.max.wait.ms", "500")           // 500ms max wait
            .set("max.partition.fetch.bytes", "1048576") // 1MB max partition fetch
            .set("session.timeout.ms", "30000")        // 30s session timeout
            .set("heartbeat.interval.ms", "3000")      // 3s heartbeat
            .set("max.poll.interval.ms", "300000")     // 5min max poll interval
            .set("enable.partition.eof", "false")      // Don't stop at EOF
            .create()?;
            
        consumer.subscribe(&topics)?;
        Ok(Self { consumer })
    }
    
    pub async fn consume_batch(&self, batch_size: usize) -> Result<Vec<BorrowedMessage>, KafkaError> {
        let mut messages = Vec::with_capacity(batch_size);
        let timeout = Duration::from_millis(1000);
        
        for _ in 0..batch_size {
            match self.consumer.recv().await {
                Ok(message) => messages.push(message),
                Err(KafkaError::MessageConsumption(RDKafkaErrorCode::PartitionEOF)) => break,
                Err(e) => return Err(e),
            }
        }
        
        Ok(messages)
    }
    
    pub async fn commit_batch(&self, messages: &[BorrowedMessage]) -> Result<(), KafkaError> {
        if let Some(last_message) = messages.last() {
            self.consumer.commit_message(last_message, CommitMode::Async)?;
        }
        Ok(())
    }
}
```

#### **Stream Processing Optimization**

```rust
// High-throughput stream processing
pub struct StreamProcessor {
    consumer: OptimizedKafkaConsumer,
    producer: OptimizedKafkaProducer,
    processing_pool: ThreadPool,
}

impl StreamProcessor {
    pub async fn process_stream<T, U>(
        &self,
        input_topic: &str,
        output_topic: &str,
        processor: impl Fn(T) -> Result<U, ProcessingError> + Send + Sync + 'static,
    ) -> Result<(), KafkaError>
    where
        T: DeserializeOwned + Send + 'static,
        U: Serialize + Send + 'static,
    {
        let batch_size = 100;
        let processor = Arc::new(processor);
        
        loop {
            // Consume batch of messages
            let messages = self.consumer.consume_batch(batch_size).await?;
            if messages.is_empty() {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
            
            // Process messages in parallel
            let mut processed_messages = Vec::new();
            let mut tasks = Vec::new();
            
            for message in messages {
                let payload = message.payload().ok_or(KafkaError::MessageConsumption(
                    RDKafkaErrorCode::MessageSizeTooLarge
                ))?;
                
                let input: T = serde_json::from_slice(payload)?;
                let processor = Arc::clone(&processor);
                
                let task = tokio::spawn(async move {
                    processor(input)
                });
                
                tasks.push(task);
            }
            
            // Wait for all processing to complete
            for task in tasks {
                match task.await {
                    Ok(Ok(output)) => processed_messages.push(output),
                    Ok(Err(e)) => tracing::error!("Processing error: {}", e),
                    Err(e) => tracing::error!("Task error: {}", e),
                }
            }
            
            // Send processed messages
            if !processed_messages.is_empty() {
                self.producer.send_batch(output_topic, processed_messages).await?;
            }
            
            // Commit consumed messages
            self.consumer.commit_batch(&messages).await?;
        }
    }
}
```

### **Performance Monitoring and Metrics**

```rust
// Comprehensive Kafka metrics collection
pub struct KafkaMetricsCollector {
    registry: MetricsRegistry,
    consumer_lag_gauge: Gauge,
    throughput_counter: Counter,
    processing_duration_histogram: Histogram,
}

impl KafkaMetricsCollector {
    pub fn new() -> Self {
        let registry = MetricsRegistry::new();
        
        Self {
            consumer_lag_gauge: registry.gauge("kafka_consumer_lag_messages"),
            throughput_counter: registry.counter("kafka_messages_processed_total"),
            processing_duration_histogram: registry.histogram("kafka_message_processing_duration_seconds"),
            registry,
        }
    }
    
    pub async fn collect_consumer_lag(&self, topic: &str, partition: i32) -> Result<(), MetricsError> {
        // Get high water mark and current offset
        let metadata = self.get_topic_metadata(topic).await?;
        let current_offset = self.get_consumer_offset(topic, partition).await?;
        let high_water_mark = metadata.partitions[partition as usize].high_water_mark;
        
        let lag = high_water_mark - current_offset;
        self.consumer_lag_gauge.set(lag as f64);
        
        Ok(())
    }
    
    pub fn record_message_processed(&self, topic: &str, processing_time: Duration) {
        self.throughput_counter.increment(&[("topic", topic)]);
        self.processing_duration_histogram.observe(processing_time.as_secs_f64());
    }
}
```

### **Health Checks & Monitoring**

```bash
# Comprehensive health checks
grpcurl -plaintext localhost:8022 grpc.health.v1.Health/Check

# Metrics endpoint with Kafka-specific metrics
curl http://localhost:9022/metrics | grep kafka

# Topic metrics and consumer lag
grpcurl -plaintext localhost:8022 usc.kafka.v1.Monitoring/GetTopicMetrics
grpcurl -plaintext localhost:8022 usc.kafka.v1.Monitoring/GetConsumerLag

# Kafka cluster health and topic information
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --describe

# Consumer group information
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group usc-platform-services

# Kafka log analysis
docker exec kafka kafka-log-dirs --bootstrap-server localhost:9092 --describe

# Performance testing
docker exec kafka kafka-producer-perf-test --topic usc.test.performance --num-records 10000 --record-size 1024 --throughput 1000 --producer-props bootstrap.servers=localhost:9092

docker exec kafka kafka-consumer-perf-test --topic usc.test.performance --messages 10000 --bootstrap-server localhost:9092
```

### **Monitoring Dashboards**

```yaml
# Grafana dashboard configuration for Kafka monitoring
Kafka_Cluster_Health:
  - Broker availability and status
  - Topic partition distribution
  - Replication factor compliance
  - Disk usage per broker

Message_Throughput:
  - Messages per second (producer/consumer)
  - Bytes per second throughput
  - Batch size distribution
  - Compression ratio

Consumer_Performance:
  - Consumer lag by topic/partition
  - Processing time distribution
  - Error rate by consumer group
  - Rebalancing frequency

Producer_Performance:
  - Send rate and latency
  - Batch size and linger time
  - Retry rate and failure rate
  - Buffer utilization

System_Resources:
  - CPU usage by Kafka processes
  - Memory usage and GC metrics
  - Network I/O by broker
  - Disk I/O and storage usage
```

### **Troubleshooting**

| Issue | Symptoms | Solution |
|-------|----------|----------|
| High consumer lag | Delayed message processing | Scale consumers or increase partitions |
| Schema validation errors | Message rejection | Check schema registry and message format |
| Connection timeouts | Kafka broker unreachable | Verify KAFKA_BROKERS configuration |
| Memory issues | High memory usage | Tune KAFKA_BUFFER_MEMORY and batch settings |
| Rebalancing issues | Consumer group instability | Check KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS |

## 🔄 **EVENT STREAMING PATTERNS**

### **Circular Dependency Resolution Patterns**

Service-22 Kafka Messaging resolves circular dependencies between services using event-driven patterns:

#### **Pattern 1: Blockchain ↔ Wallet Circular Dependency**

```rust
// Problem: Service-04 Blockchain ↔ Service-05 Wallet circular dependency
// Solution: Event-driven balance synchronization

// Service-04 Blockchain: Publishes balance update events
pub struct BlockchainEventPublisher {
    kafka_producer: KafkaProducer,
}

impl BlockchainEventPublisher {
    pub async fn publish_balance_update(
        &self,
        user_id: Uuid,
        old_balance: Decimal,
        new_balance: Decimal,
        transaction_hash: String,
        block_number: u64,
    ) -> Result<(), KafkaError> {
        let event = BalanceUpdateEvent {
            event_id: Uuid::new_v4(),
            user_id,
            old_balance,
            new_balance,
            transaction_hash,
            block_number,
            timestamp: Utc::now(),
            event_type: "balance_update".to_string(),
        };
        
        // Publish to dedicated balance update topic
        self.kafka_producer
            .send("usc.wallet.balance_updates", &event)
            .await?;
            
        tracing::info!(
            user_id = %user_id,
            transaction_hash = %transaction_hash,
            block_number = block_number,
            "Balance update event published"
        );
        
        Ok(())
    }
    
    pub async fn publish_transaction_confirmation(
        &self,
        transaction_hash: String,
        status: TransactionStatus,
        confirmations: u32,
    ) -> Result<(), KafkaError> {
        let event = TransactionConfirmationEvent {
            transaction_hash,
            status,
            confirmations,
            timestamp: Utc::now(),
        };
        
        self.kafka_producer
            .send("usc.blockchain.transactions", &event)
            .await
    }
}

// Service-05 Wallet: Consumes balance update events
pub struct WalletEventConsumer {
    kafka_consumer: KafkaConsumer,
    wallet_repository: WalletRepository,
    cache_service: CacheService,
}

impl WalletEventConsumer {
    pub async fn handle_balance_update(&self, event: BalanceUpdateEvent) -> Result<(), WalletError> {
        // Update local wallet balance
        self.wallet_repository
            .update_balance(event.user_id, event.new_balance)
            .await?;
            
        // Invalidate cache for real-time updates
        self.cache_service
            .invalidate_user_balance(event.user_id)
            .await?;
            
        // Publish wallet update event for other services
        self.publish_wallet_updated_event(event.user_id, event.new_balance).await?;
        
        tracing::info!(
            user_id = %event.user_id,
            new_balance = %event.new_balance,
            transaction_hash = %event.transaction_hash,
            "Wallet balance updated from blockchain event"
        );
        
        Ok(())
    }
}
```

#### **Pattern 2: Social ↔ Rewards Circular Dependency**

```rust
// Problem: Service-09 Social ↔ Service-10 Rewards circular dependency
// Solution: Async reward calculation via events

// Service-09 Social: Publishes user action events
pub struct SocialEventPublisher {
    kafka_producer: KafkaProducer,
}

impl SocialEventPublisher {
    pub async fn publish_user_action(
        &self,
        user_id: Uuid,
        action_type: SocialActionType,
        target_id: Option<Uuid>,
        metadata: serde_json::Value,
    ) -> Result<(), KafkaError> {
        let event = UserActionEvent {
            event_id: Uuid::new_v4(),
            user_id,
            action_type,
            target_id,
            metadata,
            timestamp: Utc::now(),
        };
        
        // Publish to social actions topic for reward calculation
        self.kafka_producer
            .send("usc.social.actions", &event)
            .await?;
            
        // Also publish to analytics topic
        self.kafka_producer
            .send("usc.system.analytics", &event)
            .await?;
            
        Ok(())
    }
}

// Service-10 Rewards: Consumes social action events
pub struct RewardsEventConsumer {
    kafka_consumer: KafkaConsumer,
    kafka_producer: KafkaProducer,
    rewards_engine: RewardsEngine,
}

impl RewardsEventConsumer {
    pub async fn handle_social_action(&self, event: UserActionEvent) -> Result<(), RewardsError> {
        // Calculate rewards based on action
        let reward_calculation = self.rewards_engine
            .calculate_reward(event.user_id, event.action_type, &event.metadata)
            .await?;
            
        if let Some(reward) = reward_calculation {
            // Publish reward distribution event
            let reward_event = RewardDistributedEvent {
                event_id: Uuid::new_v4(),
                user_id: event.user_id,
                reward_type: reward.reward_type,
                amount: reward.amount,
                source_action: event.action_type,
                timestamp: Utc::now(),
            };
            
            self.kafka_producer
                .send("usc.rewards.distributions", &reward_event)
                .await?;
                
            tracing::info!(
                user_id = %event.user_id,
                reward_amount = %reward.amount,
                action_type = ?event.action_type,
                "Reward distributed for social action"
            );
        }
        
        Ok(())
    }
}
```

#### **Pattern 3: AI ↔ Recommendation Circular Dependency**

```rust
// Problem: Service-13 AI ↔ Service-19 Recommendation circular dependency
// Solution: Bidirectional model updates via events

// Service-13 AI: Publishes model update events
pub struct AIEventPublisher {
    kafka_producer: KafkaProducer,
}

impl AIEventPublisher {
    pub async fn publish_model_update(
        &self,
        model_id: String,
        model_version: String,
        performance_metrics: ModelMetrics,
    ) -> Result<(), KafkaError> {
        let event = ModelUpdateEvent {
            model_id,
            model_version,
            performance_metrics,
            timestamp: Utc::now(),
        };
        
        self.kafka_producer
            .send("usc.ai.model_updates", &event)
            .await
    }
}

// Service-19 Recommendation: Consumes model updates and provides feedback
pub struct RecommendationEventHandler {
    kafka_consumer: KafkaConsumer,
    kafka_producer: KafkaProducer,
    recommendation_engine: RecommendationEngine,
}

impl RecommendationEventHandler {
    pub async fn handle_model_update(&self, event: ModelUpdateEvent) -> Result<(), RecommendationError> {
        // Update recommendation algorithms with new model
        self.recommendation_engine
            .update_model(event.model_id, event.model_version)
            .await?;
            
        // Publish feedback event back to AI service
        let feedback_event = ModelFeedbackEvent {
            model_id: event.model_id,
            feedback_type: FeedbackType::ModelUpdated,
            performance_data: self.get_recommendation_performance().await?,
            timestamp: Utc::now(),
        };
        
        self.kafka_producer
            .send("usc.ai.model_feedback", &feedback_event)
            .await?;
            
        Ok(())
    }
}
```

### **Event Ordering and Consistency Guarantees**

```rust
// Event ordering for critical operations
pub struct EventOrderingManager {
    kafka_producer: KafkaProducer,
}

impl EventOrderingManager {
    pub async fn publish_ordered_events(
        &self,
        user_id: Uuid,
        events: Vec<OrderedEvent>,
    ) -> Result<(), KafkaError> {
        // Use user_id as partition key to ensure ordering
        let partition_key = user_id.to_string();
        
        for event in events {
            self.kafka_producer
                .send_with_key("usc.ordered.events", &partition_key, &event)
                .await?;
        }
        
        Ok(())
    }
}

// Idempotent event processing
pub struct IdempotentEventProcessor {
    processed_events: HashSet<Uuid>,
    redis_client: RedisClient,
}

impl IdempotentEventProcessor {
    pub async fn process_event<T>(&mut self, event_id: Uuid, event: T, handler: impl Fn(T) -> Result<(), ProcessingError>) -> Result<(), ProcessingError> {
        // Check if event already processed
        let cache_key = format!("processed_event:{}", event_id);
        let already_processed: bool = self.redis_client
            .exists(&cache_key)
            .await
            .unwrap_or(false);
            
        if already_processed {
            tracing::warn!(event_id = %event_id, "Event already processed, skipping");
            return Ok(());
        }
        
        // Process event
        handler(event)?;
        
        // Mark as processed (TTL: 24 hours)
        self.redis_client
            .setex(&cache_key, 86400, "processed")
            .await?;
            
        Ok(())
    }
}
```

### **Dead Letter Queue Implementation**

```rust
// Dead letter queue for failed message processing
pub struct DeadLetterQueueManager {
    kafka_producer: KafkaProducer,
    retry_policy: RetryPolicy,
}

impl DeadLetterQueueManager {
    pub async fn handle_failed_message<T>(
        &self,
        original_topic: &str,
        message: &T,
        error: &ProcessingError,
        attempt_count: u32,
    ) -> Result<(), KafkaError> 
    where
        T: Serialize,
    {
        if attempt_count < self.retry_policy.max_retries {
            // Schedule retry with exponential backoff
            let delay = self.retry_policy.calculate_delay(attempt_count);
            
            let retry_message = RetryMessage {
                original_topic: original_topic.to_string(),
                message: serde_json::to_value(message)?,
                error: error.to_string(),
                attempt_count: attempt_count + 1,
                scheduled_retry_time: Utc::now() + delay,
            };
            
            self.kafka_producer
                .send("usc.retry.queue", &retry_message)
                .await?;
        } else {
            // Send to dead letter queue
            let dlq_message = DeadLetterMessage {
                original_topic: original_topic.to_string(),
                message: serde_json::to_value(message)?,
                final_error: error.to_string(),
                total_attempts: attempt_count,
                failed_at: Utc::now(),
            };
            
            self.kafka_producer
                .send("usc.dead_letter.queue", &dlq_message)
                .await?;
                
            tracing::error!(
                original_topic = original_topic,
                attempts = attempt_count,
                error = %error,
                "Message sent to dead letter queue"
            );
        }
        
        Ok(())
    }
}
```

## 🎯 **Kafka Messaging Service provides enterprise-grade event streaming infrastructure for the USC Social Media Platform with KRaft mode, high performance, and reliable message delivery using Rust!**

## 🔗 **INTEGRATION WITH USC ECOSYSTEM**

### **Service Integration Patterns**

Service-22 Kafka Messaging acts as the central event streaming backbone for the entire USC Platform ecosystem, enabling asynchronous communication between all 24 services.

#### **Event-Driven Architecture**

```mermaid
graph TB
    subgraph "Event Producers"
        BC[Service-04 Blockchain]
        WALLET[Service-05 Wallet]
        SOCIAL[Service-09 Social]
        REWARDS[Service-10 Rewards]
        COMMERCE[Service-14 Commerce]
        JOBS[Service-23 Jobs-Grab]
        WORLD[Service-24 World]
    end
    
    subgraph "Kafka Messaging Hub"
        KAFKA[Service-22 Kafka]
        TOPICS[Event Topics]
    end
    
    subgraph "Event Consumers"
        NOTIF[Service-15 Notification]
        ANALYTICS[Service-17 Analytics]
        RECOMMEND[Service-19 Recommendation]
        AI[Service-13 AI]
    end
    
    BC --> KAFKA
    WALLET --> KAFKA
    SOCIAL --> KAFKA
    REWARDS --> KAFKA
    COMMERCE --> KAFKA
    JOBS --> KAFKA
    
    KAFKA --> TOPICS
    TOPICS --> NOTIF
    TOPICS --> ANALYTICS
    TOPICS --> RECOMMEND
    TOPICS --> AI
```

#### **Cross-Service Event Flow**

1. **Blockchain Events** → Wallet Balance Updates → Notification Triggers
2. **Social Activities** → Reward Calculations → Analytics Processing
3. **Commerce Orders** → Payment Processing → Inventory Updates
4. **Job Applications** → Matching Algorithms → Notification Delivery

#### **Integration Benefits**

- **Decoupling**: Services communicate without direct dependencies
- **Scalability**: Horizontal scaling of event processing
- **Reliability**: Event persistence and replay capabilities
- **Real-time**: Low-latency event streaming for live updates
- **Audit Trail**: Complete event history for compliance and debugging

### **Service Dependencies**

#### **Required Dependencies**
- **Apache Kafka**: Core event streaming platform
- **Schema Registry**: Event schema management and evolution
- **ScyllaDB**: Event metadata and consumer offset storage
- **Redis**: Real-time event caching and deduplication

#### **Optional Dependencies**
- **Service-15 Notification**: Event-driven notification delivery
- **Service-17 Analytics**: Real-time analytics and reporting
- **Service-13 AI**: Event-based ML model training and inference

### **Event Schema Management**

All events follow standardized USC Platform event schema:

```rust
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct USCPlatformEvent {
    pub event_id: String,
    pub event_type: String,
    pub service_id: u8,
    pub user_id: Option<String>,
    pub timestamp: DateTime<Utc>,
    pub payload: serde_json::Value,
    pub metadata: EventMetadata,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct EventMetadata {
    pub correlation_id: String,
    pub trace_id: String,
    pub version: String,
    pub source: String,
}
```

This integration ensures reliable, scalable, and maintainable event-driven communication across the entire USC Platform ecosystem.