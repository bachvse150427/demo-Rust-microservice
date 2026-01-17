-- Migration: Create Dead Letter Queue (DLQ) messages table
-- Purpose: Store failed messages for retry and debugging
-- Date: 2026-01-05

CREATE TABLE IF NOT EXISTS kafka.dlq_messages (
    dlq_message_id BLOB PRIMARY KEY,
    original_topic TEXT,
    original_partition INT,
    original_offset BIGINT,
    message_key TEXT,
    message_payload BLOB,
    error_reason TEXT,
    error_code TEXT,
    source_service TEXT,
    correlation_id BLOB,
    retry_count INT,
    next_retry_at BIGINT,
    created_at BIGINT,
    last_attempt_at BIGINT,
    status INT
) WITH default_time_to_live = 2592000;  -- 30 days TTL

-- Create index on original_topic for efficient queries by topic
CREATE INDEX IF NOT EXISTS idx_dlq_original_topic ON kafka.dlq_messages (original_topic);

-- Create index on status for efficient queries by status (0=pending, 1=retrying, 2=failed, 3=resolved)
CREATE INDEX IF NOT EXISTS idx_dlq_status ON kafka.dlq_messages (status);
