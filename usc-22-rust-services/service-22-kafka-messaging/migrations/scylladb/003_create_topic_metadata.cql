-- Migration: Create topic_metadata table
-- Service: Service-22 Kafka Messaging
-- Description: Stores Kafka topic metadata and configuration

USE kafka_db;

CREATE TABLE IF NOT EXISTS topic_metadata (
    topic_name TEXT PRIMARY KEY,
    partitions INT,
    replication_factor INT,
    configs BLOB,
    description TEXT,
    owner_service TEXT,
    status TEXT,
    created_at TIMESTAMP,
    updated_at TIMESTAMP
);

-- Secondary indexes for filtering
CREATE INDEX IF NOT EXISTS idx_topic_metadata_owner_service ON topic_metadata(owner_service);
CREATE INDEX IF NOT EXISTS idx_topic_metadata_status ON topic_metadata(status);

-- Comments
-- Note: configs is stored as BLOB (Protobuf: TopicConfigs message) for better performance
-- Note: Primary key is topic_name (simple partition key)

