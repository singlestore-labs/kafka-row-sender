-- Kafka Row Sender: Database Schema for SingleStoreDB
-- Run this script to initialize the watermark and outbox tables

-- Watermark tracking table
-- Stores the last processed WatermarkId for each source table
-- Using rowstore for transactional workload
CREATE ROWSTORE TABLE IF NOT EXISTS kafka_row_sender_watermark (
    source_table VARCHAR(255) NOT NULL PRIMARY KEY,
    last_watermark_id BIGINT NOT NULL DEFAULT 0,
    updated_at DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)
);

-- Outbox table
-- Stores rows pending delivery to Kafka
-- Using rowstore for transactional workload
-- Primary key on (source_table, source_watermark_id) ensures uniqueness
CREATE ROWSTORE TABLE IF NOT EXISTS kafka_row_sender_outbox (
    source_table VARCHAR(255) NOT NULL,
    source_watermark_id BIGINT NOT NULL,
    kafka_topic VARCHAR(255) NOT NULL,
    kafka_key VARCHAR(255),
    payload JSON NOT NULL,
    created_at DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6),
    retry_count INT NOT NULL DEFAULT 0,
    last_error TEXT,
    PRIMARY KEY (source_table, source_watermark_id),
    KEY idx_created_at (created_at)
);
