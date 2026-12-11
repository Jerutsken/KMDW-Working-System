DELETE FROM stg.rejects
WHERE source_name IN (
    'public.kafka_messages_airport_raw',
    'bronze.kafka_raw_history',
    'bronze.kafka_messages'
);
DELETE FROM stg.quality_log
WHERE source_name IN (
    'public.kafka_messages_airport_raw',
    'bronze.kafka_raw_history',
    'bronze.kafka_messages'
);
DROP TABLE IF EXISTS stg.kafka_status_clean;

CREATE TABLE stg.kafka_status_clean AS
WITH source_rows AS (
    SELECT
        source_name,
        NULLIF(TRIM(event_id), '') AS event_id,
        COALESCE(NULLIF(TRIM(flight_id), ''), 'UNKNOWN') AS flight_id,
        CASE
            WHEN TRIM(flight_date) ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
                THEN TRIM(flight_date)::DATE
            ELSE NULL
        END AS flight_date,
        NULLIF(TRIM(status), '') AS status,
        delay_minutes,
        update_time,
        ROW_NUMBER() OVER (
            PARTITION BY NULLIF(TRIM(event_id), '')
            ORDER BY update_time DESC NULLS LAST, source_priority DESC,
                     import_row_number DESC NULLS LAST,
                     topic, partition_id DESC, offset_id DESC, raw_text DESC
        ) AS rn
    FROM bronze.v_kafka_source_records
),
valid_events AS (
    SELECT *
    FROM source_rows
    WHERE event_id IS NOT NULL
      AND flight_date IS NOT NULL
      AND status IS NOT NULL
      AND update_time IS NOT NULL
)
SELECT
    event_id,
    flight_id,
    flight_date,
    status,
    CASE WHEN status = 'Cancelled' THEN 0 ELSE delay_minutes END AS delay_minutes,
    update_time
FROM valid_events
WHERE rn = 1;

WITH checked AS (
    SELECT
        source_name,
        raw_text,
        NULLIF(TRIM(event_id), '') AS event_id,
        flight_date,
        NULLIF(TRIM(status), '') AS status,
        update_time,
        ROW_NUMBER() OVER (
            PARTITION BY NULLIF(TRIM(event_id), '')
            ORDER BY update_time DESC NULLS LAST, source_priority DESC,
                     import_row_number DESC NULLS LAST,
                     topic, partition_id DESC, offset_id DESC, raw_text DESC
        ) AS rn
    FROM bronze.v_kafka_source_records
)
INSERT INTO stg.rejects (source_name, raw_text, reason)
SELECT
    source_name,
    raw_text,
    CASE
        WHEN event_id IS NULL THEN 'missing event_id'
        WHEN flight_date IS NULL THEN 'missing flight_date'
        WHEN status IS NULL THEN 'missing status'
        WHEN update_time IS NULL THEN 'missing update_time'
        ELSE 'repeated event_id; latest update_time retained'
    END
FROM checked
WHERE event_id IS NULL OR flight_date IS NULL OR status IS NULL
   OR update_time IS NULL OR rn > 1;

INSERT INTO stg.quality_log (
    source_name, record_key, column_name, original_value, action_taken, reason
)
SELECT DISTINCT
    source.source_name,
    clean.event_id,
    'delay_minutes',
    source.delay_minutes::TEXT,
    'FIXED',
    'Cancelled flight cannot have delay minutes; set to 0'
FROM bronze.v_kafka_source_records AS source
JOIN stg.kafka_status_clean AS clean
  ON clean.event_id = NULLIF(TRIM(source.event_id), '')
 AND clean.update_time = source.update_time
WHERE clean.status = 'Cancelled'
  AND COALESCE(source.delay_minutes, 0) <> 0
UNION
SELECT DISTINCT
    source.source_name,
    clean.event_id,
    'flight_id',
    COALESCE(NULLIF(TRIM(source.flight_id), ''), '(blank)'),
    'FLAGGED',
    'Blank flight_id; the status load will use UNKNOWN'
FROM bronze.v_kafka_source_records AS source
JOIN stg.kafka_status_clean AS clean
  ON clean.event_id = NULLIF(TRIM(source.event_id), '')
 AND clean.update_time = source.update_time
WHERE clean.flight_id = 'UNKNOWN';
