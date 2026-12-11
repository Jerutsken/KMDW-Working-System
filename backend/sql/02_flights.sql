DELETE FROM stg.rejects WHERE source_name = 'public.flights_raw';
DELETE FROM stg.quality_log WHERE source_name = 'public.flights_raw';
DROP TABLE IF EXISTS stg.flight_clean;

CREATE TABLE stg.flight_clean AS
SELECT flight_key, airline_key, origin_airport_key, destination_airport_key, aircraft_type
FROM (
    SELECT
        UPPER(TRIM(source."FlightKey")) AS flight_key,
        LEFT(UPPER(TRIM(source."FlightKey")), 2) AS airline_key,
        CASE UPPER(TRIM(source."OriginAirportKey"))
            WHEN 'JK' THEN 'JFK'
            WHEN '' THEN 'UNKNOWN'
            ELSE COALESCE(UPPER(TRIM(source."OriginAirportKey")), 'UNKNOWN')
        END AS origin_airport_key,
        CASE UPPER(TRIM(source."DestinationAirportKey"))
            WHEN 'JK' THEN 'JFK'
            WHEN '' THEN 'UNKNOWN'
            ELSE COALESCE(UPPER(TRIM(source."DestinationAirportKey")), 'UNKNOWN')
        END AS destination_airport_key,
        COALESCE(NULLIF(TRIM(source."AircraftType"), ''), 'Unknown') AS aircraft_type,
        ROW_NUMBER() OVER (
            PARTITION BY UPPER(TRIM(source."FlightKey"))
            ORDER BY TRIM(source."OriginAirportKey")
        ) AS rn
    FROM public.flights_raw AS source
    WHERE COALESCE(TRIM(source."FlightKey"), '') <> ''
) AS normalized
WHERE rn = 1;

ALTER TABLE stg.flight_clean
    ADD PRIMARY KEY (flight_key);

INSERT INTO stg.quality_log (
    source_name, record_key, column_name, original_value, action_taken, reason
)
SELECT
    'public.flights_raw', TRIM(source."FlightKey"), 'OriginAirportKey',
    source."OriginAirportKey", 'FIXED', 'airport code typo JK corrected to JFK'
FROM public.flights_raw AS source
WHERE UPPER(TRIM(source."OriginAirportKey")) = 'JK'
UNION ALL
SELECT
    'public.flights_raw', TRIM(source."FlightKey"), 'DestinationAirportKey',
    source."DestinationAirportKey", 'FIXED', 'airport code typo JK corrected to JFK'
FROM public.flights_raw AS source
WHERE UPPER(TRIM(source."DestinationAirportKey")) = 'JK';

INSERT INTO stg.rejects (source_name, raw_text, reason)
SELECT
    'public.flights_raw',
    CONCAT_WS(',', source."FlightKey", source."OriginAirportKey",
              source."DestinationAirportKey", source."AircraftType"),
    'missing flight key'
FROM public.flights_raw AS source
WHERE COALESCE(TRIM(source."FlightKey"), '') = '';
