-- Migration: Create keyspace for Service-22 Kafka Messaging
-- Service: Service-22 Kafka Messaging
-- Description: Creates keyspace for Kafka messaging metadata storage

-- Create keyspace with replication strategy
CREATE KEYSPACE IF NOT EXISTS kafka_db
WITH REPLICATION = {
    'class': 'SimpleStrategy',
    'replication_factor': 2
};

-- Use keyspace
USE kafka_db;

-- Note: COMMENT ON KEYSPACE is not supported in ScyllaDB/Cassandra 3.0.8
-- Keyspace description: Service-22 Kafka Messaging metadata storage

