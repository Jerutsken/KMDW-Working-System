DELETE FROM stg.rejects WHERE source_name = 'public.airlines_raw';
DELETE FROM stg.quality_log WHERE source_name = 'public.airlines_raw';
DROP TABLE IF EXISTS stg.airline_clean;

CREATE TABLE stg.airline_clean AS
SELECT airline_key, airline_name, alliance
FROM (
    SELECT
        UPPER(TRIM(source."AirlineKey")) AS airline_key,
        TRIM(source."AirlineName") AS airline_name,
        COALESCE(NULLIF(TRIM(source."Alliance"), ''), 'None') AS alliance,
        ROW_NUMBER() OVER (
            PARTITION BY UPPER(TRIM(source."AirlineKey"))
            ORDER BY TRIM(source."AirlineName")
        ) AS rn
    FROM public.airlines_raw AS source
    WHERE COALESCE(TRIM(source."AirlineKey"), '') <> ''
) AS normalized
WHERE rn = 1;

ALTER TABLE stg.airline_clean
    ADD PRIMARY KEY (airline_key);

INSERT INTO stg.quality_log (
    source_name, record_key, column_name, original_value, action_taken, reason
)
SELECT
    'public.airlines_raw',
    TRIM(source."AirlineKey"),
    'Alliance',
    COALESCE(source."Alliance", '(NULL)'),
    'DEFAULTED',
    'blank alliance set to None'
FROM public.airlines_raw AS source
WHERE COALESCE(TRIM(source."Alliance"), '') = '';

INSERT INTO stg.rejects (source_name, raw_text, reason)
SELECT
    'public.airlines_raw',
    CONCAT_WS(',', source."AirlineKey", source."AirlineName", source."Alliance"),
    'missing airline key'
FROM public.airlines_raw AS source
WHERE COALESCE(TRIM(source."AirlineKey"), '') = '';
