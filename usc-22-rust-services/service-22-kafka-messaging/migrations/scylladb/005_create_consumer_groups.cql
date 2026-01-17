-- Migration: Create consumer_groups table
-- Service: Service-22 Kafka Messaging
-- Description: Stores consumer group metadata and state

USE kafka_db;

CREATE TABLE IF NOT EXISTS consumer_groups (
    group_id BLOB PRIMARY KEY,
    state INT,
    protocol_type TEXT,
    protocol TEXT,
    members BLOB,
    coordinator TEXT,
    description TEXT,
    owner_service TEXT,
    created_at TIMESTAMP,
    updated_at TIMESTAMP
);

-- Secondary indexes for filtering
CREATE INDEX IF NOT EXISTS idx_consumer_groups_owner_service ON consumer_groups(owner_service);
CREATE INDEX IF NOT EXISTS idx_consumer_groups_state ON consumer_groups(state);
CREATE INDEX IF NOT EXISTS idx_consumer_groups_coordinator ON consumer_groups(coordinator);

-- Comments
-- Note: state is stored as INT (0=Empty, 1=Stable, 2=PreparingRebalance, 3=CompletingRebalance, 4=Dead)
-- Note: members is stored as BLOB (Protobuf: ConsumerGroupMembers message) for better performance
-- Note: Primary key is group_id (simple partition key, UUID v7 as BLOB 16 bytes)

