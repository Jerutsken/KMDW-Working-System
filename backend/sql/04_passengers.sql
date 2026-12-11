DELETE FROM stg.rejects WHERE source_name = 'public.passengers_raw';
DELETE FROM stg.quality_log WHERE source_name = 'public.passengers_raw';
DROP TABLE IF EXISTS stg.passenger_crosswalk;
DROP TABLE IF EXISTS stg.passenger_clean;
DROP VIEW IF EXISTS stg.v_passenger_parsed;

CREATE VIEW stg.v_passenger_parsed AS
WITH source_rows AS (
    SELECT
        source."PassengerKey" AS raw_key,
        source."FullName" AS raw_name,
        source."Email" AS raw_email,
        source."LoyaltyStatus" AS raw_loyalty,
        (source."PassengerKey" IS NOT NULL)::INT
        + (source."FullName" IS NOT NULL)::INT
        + (source."Email" IS NOT NULL)::INT
        + (source."LoyaltyStatus" IS NOT NULL)::INT AS field_count
    FROM public.passengers_raw AS source
),
normalized AS (
    SELECT
        source_rows.*,
        CASE
            WHEN field_count <> 4 THEN NULL
            WHEN TRIM(raw_key) = 'P1L1592' THEN 'P1592'
            WHEN TRIM(raw_key) = 'P1VII-1798' THEN 'P1798'
            WHEN TRIM(raw_key) = 'P1P1937' THEN 'P1937'
            WHEN TRIM(raw_key) = 'P2Note: 2758' THEN 'P2758'
            WHEN TRIM(raw_key) ~ '^P[0-9]+$'
                THEN 'P' || SUBSTRING(TRIM(raw_key) FROM 2)::INT::TEXT
            ELSE NULL
        END AS passenger_key,
        TRIM(raw_name) AS full_name,
        CASE
            WHEN TRIM(raw_key) ~ '^P0[0-9]+$'
                THEN LOWER(REGEXP_REPLACE(TRIM(raw_name), '\s+', '.', 'g')) || '@example.com'
            WHEN LOWER(TRIM(raw_email)) ~ '^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$'
                THEN LOWER(TRIM(raw_email))
            ELSE NULL
        END AS email,
        COALESCE(INITCAP(NULLIF(TRIM(raw_loyalty), '')), 'Unknown') AS loyalty
    FROM source_rows
)
SELECT
    normalized.*,
    CASE
        WHEN field_count <> 4 THEN 'note line, not a passenger record'
        WHEN LOWER(TRIM(raw_key)) = 'passengerkey' THEN 'repeated header row'
        WHEN passenger_key IS NULL THEN 'corrupted passenger key'
        ELSE NULL
    END AS reject_reason
FROM normalized;

INSERT INTO stg.rejects (source_name, raw_text, reason)
SELECT
    'public.passengers_raw',
    CONCAT_WS(',', raw_key, raw_name, raw_email, raw_loyalty),
    reject_reason
FROM stg.v_passenger_parsed
WHERE reject_reason IS NOT NULL;

CREATE TABLE stg.passenger_clean AS
SELECT passenger_key AS passengerkey, full_name, email, loyalty
FROM (
    SELECT
        parsed.*,
        ROW_NUMBER() OVER (
            PARTITION BY COALESCE(email, passenger_key)
            ORDER BY SUBSTRING(passenger_key FROM 2)::INT DESC
        ) AS rn
    FROM stg.v_passenger_parsed AS parsed
    WHERE reject_reason IS NULL
) AS ordered
WHERE rn = 1;

ALTER TABLE stg.passenger_clean
    ADD PRIMARY KEY (passengerkey);

CREATE TABLE stg.passenger_crosswalk AS
SELECT passenger_key AS old_key, kept_key, full_name, old_loyalty, kept_loyalty
FROM (
    SELECT
        parsed.passenger_key,
        parsed.full_name,
        parsed.loyalty AS old_loyalty,
        FIRST_VALUE(parsed.passenger_key) OVER key_group AS kept_key,
        FIRST_VALUE(parsed.loyalty) OVER key_group AS kept_loyalty
    FROM stg.v_passenger_parsed AS parsed
    WHERE parsed.reject_reason IS NULL
    WINDOW key_group AS (
        PARTITION BY COALESCE(parsed.email, parsed.passenger_key)
        ORDER BY SUBSTRING(parsed.passenger_key FROM 2)::INT DESC
    )
) AS grouped
WHERE passenger_key <> kept_key;

ALTER TABLE stg.passenger_crosswalk
    ADD PRIMARY KEY (old_key);

INSERT INTO stg.quality_log (
    source_name, record_key, column_name, original_value, action_taken, reason
)
SELECT
    'public.passengers_raw', parsed.passenger_key, 'PassengerKey',
    parsed.raw_key, 'FIXED',
    CASE
        WHEN TRIM(parsed.raw_key) ~ '^P0[0-9]+$' THEN 'leading zero removed from key'
        ELSE 'corrupted key repaired to ' || parsed.passenger_key
    END
FROM stg.v_passenger_parsed AS parsed
WHERE parsed.reject_reason IS NULL
  AND parsed.passenger_key <> TRIM(parsed.raw_key)
UNION ALL
SELECT
    'public.passengers_raw', parsed.passenger_key, 'Email',
    parsed.raw_email, 'FIXED',
    CASE
        WHEN TRIM(parsed.raw_key) ~ '^P0[0-9]+$'
            THEN 'email rebuilt as firstname.lastname@example.com'
        ELSE 'email normalized to lowercase'
    END
FROM stg.v_passenger_parsed AS parsed
WHERE parsed.reject_reason IS NULL
  AND parsed.email IS NOT NULL
  AND parsed.email <> LOWER(TRIM(parsed.raw_email))
UNION ALL
SELECT
    'public.passengers_raw', parsed.passenger_key, 'Email',
    parsed.raw_email, 'FIXED', 'invalid email set to NULL'
FROM stg.v_passenger_parsed AS parsed
WHERE parsed.reject_reason IS NULL
  AND parsed.email IS NULL
  AND COALESCE(TRIM(parsed.raw_email), '') <> ''
UNION ALL
SELECT
    'public.passengers_raw', crosswalk.old_key, 'PassengerKey',
    crosswalk.old_key, 'MERGED',
    'same email as ' || crosswalk.kept_key || ' - older key merged, most recent key kept'
    || CASE
        WHEN crosswalk.old_loyalty <> crosswalk.kept_loyalty
            THEN ' (tier conflict: ' || crosswalk.old_loyalty
                 || ' dropped, ' || crosswalk.kept_loyalty || ' kept)'
        ELSE ''
    END
FROM stg.passenger_crosswalk AS crosswalk;
