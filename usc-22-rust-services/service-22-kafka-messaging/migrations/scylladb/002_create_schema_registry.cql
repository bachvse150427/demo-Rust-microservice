-- Migration: Create schema_registry table
-- Service: Service-22 Kafka Messaging
-- Description: Stores schema registry metadata for Kafka message schemas
-- UUID v7 Optimization: schema_uuid stored as BLOB (16 bytes) for binary UUID storage

USE kafka_db;

CREATE TABLE IF NOT EXISTS schema_registry (
    subject TEXT,
    "version" INT,
    schema_id INT,
    "schema" TEXT,
    schema_type TEXT,
    refs BLOB,
    description TEXT,
    owner_service TEXT,
    metadata BLOB,
    compatibility_level TEXT,
    status TEXT,
    created_at TIMESTAMP,
    updated_at TIMESTAMP,
    PRIMARY KEY (subject, "version")
);

-- Secondary index for schema_id lookups
CREATE INDEX IF NOT EXISTS idx_schema_registry_schema_id ON schema_registry(schema_id);

-- Secondary indexes for filtering
CREATE INDEX IF NOT EXISTS idx_schema_registry_owner_service ON schema_registry(owner_service);
CREATE INDEX IF NOT EXISTS idx_schema_registry_status ON schema_registry(status);

-- Comments
-- Note: Protobuf fields (refs, metadata) are stored as BLOB (bytes) for better performance
-- Note: schema_uuid is generated in application layer (UUID v7), NOT stored in database
-- Note: Version calculation is handled in application layer (no triggers in ScyllaDB)
-- Note: schema_id is indexed for lookups
-- Note: Use Protobuf encode/decode instead of JSON for better performance and type safety
-- Note: "version" and "schema" are quoted because they are reserved keywords in CQL

