-- Migration: Create stream_processors table
-- Service: Service-22 Kafka Messaging
-- Description: Stores stream processor metadata and configuration

USE kafka_db;

CREATE TABLE IF NOT EXISTS stream_processors (
    processor_id BLOB PRIMARY KEY,
    processor_name TEXT,
    description TEXT,
    input_topic TEXT,
    output_topic TEXT,
    processor_type TEXT,
    processor_config TEXT,
    owner_service TEXT,
    parameters BLOB,
    parallelism INT,
    state_store TEXT,
    dependencies BLOB,
    status TEXT,
    created_at TIMESTAMP,
    updated_at TIMESTAMP
);

-- Secondary indexes for filtering
CREATE INDEX IF NOT EXISTS idx_stream_processors_owner_service ON stream_processors(owner_service);
CREATE INDEX IF NOT EXISTS idx_stream_processors_status ON stream_processors(status);
CREATE INDEX IF NOT EXISTS idx_stream_processors_input_topic ON stream_processors(input_topic);
CREATE INDEX IF NOT EXISTS idx_stream_processors_output_topic ON stream_processors(output_topic);

-- Comments
-- Note: Protobuf fields (parameters, dependencies) are stored as BLOB (bytes) for better performance
-- Note: Primary key is processor_id (simple partition key)

