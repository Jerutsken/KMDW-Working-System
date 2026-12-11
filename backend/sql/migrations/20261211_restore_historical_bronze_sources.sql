CREATE TABLE IF NOT EXISTS bronze.passenger_raw_lines (
    lineno INTEGER PRIMARY KEY CHECK (lineno > 0),
    line TEXT NOT NULL,
    parsed_key TEXT,
    parsed_name TEXT,
    parsed_email TEXT,
    parsed_loyalty TEXT,
    parsed_field_count SMALLINT NOT NULL CHECK (parsed_field_count BETWEEN 0 AND 4),
    imported_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS bronze.kafka_raw_history (
    import_row_number INTEGER PRIMARY KEY CHECK (import_row_number > 0),
    msg TEXT NOT NULL,
    event_id TEXT,
    flight_id TEXT,
    flight_date DATE,
    status TEXT,
    delay_minutes INTEGER,
    update_time TIMESTAMPTZ,
    imported_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS ix_bronze_kafka_raw_history_event_update
    ON bronze.kafka_raw_history (event_id, update_time DESC)
    WHERE event_id IS NOT NULL;

CREATE OR REPLACE VIEW bronze.v_kafka_source_records AS
SELECT
    'bronze.kafka_raw_history'::TEXT AS source_name,
    event_id,
    flight_id,
    flight_date::TEXT AS flight_date,
    status,
    delay_minutes,
    update_time,
    msg AS raw_text,
    0 AS source_priority,
    import_row_number,
    NULL::TEXT AS topic,
    NULL::INTEGER AS partition_id,
    NULL::BIGINT AS offset_id
FROM bronze.kafka_raw_history
UNION ALL
SELECT
    'bronze.kafka_messages'::TEXT,
    event_id,
    flight_id,
    flight_date::TEXT,
    status,
    delay_minutes,
    update_time,
    'base64:' || ENCODE(raw_payload, 'base64'),
    1,
    NULL::INTEGER,
    topic,
    partition_id,
    offset_id
FROM bronze.kafka_messages;
