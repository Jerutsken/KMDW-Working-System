CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE IF NOT EXISTS bronze.kafka_messages (
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL CHECK (partition_id >= 0),
    offset_id BIGINT NOT NULL CHECK (offset_id >= 0),
    message_key BYTEA,
    raw_payload BYTEA NOT NULL,
    event_id TEXT,
    flight_id TEXT,
    flight_date DATE,
    status TEXT,
    delay_minutes INTEGER,
    update_time TIMESTAMPTZ,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (topic, partition_id, offset_id)
);

CREATE INDEX IF NOT EXISTS ix_bronze_kafka_messages_event_update
    ON bronze.kafka_messages (event_id, update_time DESC)
    WHERE event_id IS NOT NULL;
