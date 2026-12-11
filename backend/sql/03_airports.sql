DELETE FROM stg.rejects WHERE source_name = 'public.airports_raw';
DELETE FROM stg.quality_log WHERE source_name = 'public.airports_raw';
DROP TABLE IF EXISTS stg.airport_clean;

CREATE TABLE stg.airport_clean AS
SELECT airportkey, airportname, city, country
FROM (
    SELECT
        normalized.*,
        ROW_NUMBER() OVER (
            PARTITION BY airportkey
            ORDER BY
                (CASE WHEN city <> 'Unknown' THEN 1 ELSE 0 END
                 + CASE WHEN country <> 'Unknown' THEN 1 ELSE 0 END) DESC,
                LENGTH(airportname) DESC,
                airportname COLLATE "C" DESC
        ) AS rn
    FROM (
        SELECT
            UPPER(TRIM(source."AirportKey")) AS airportkey,
            TRIM(source."AirportName") AS airportname,
            COALESCE(NULLIF(TRIM(source."City"), ''), 'Unknown') AS city,
            CASE
                WHEN NULLIF(TRIM(source."Country"), '') IS NULL THEN 'Unknown'
                WHEN UPPER(TRIM(source."Country")) IN
                    ('USA', 'US', 'U.S.A.', 'U.S.', 'UNITED STATES',
                     'UNITED STATES OF AMERICA')
                    THEN 'United States of America'
                WHEN UPPER(TRIM(source."Country")) IN
                    ('UK', 'U.K.', 'UNITED KINGDOM', 'GREAT BRITAIN',
                     'SCOTLAND', 'ENGLAND', 'WALES')
                    THEN 'United Kingdom'
                ELSE TRIM(source."Country")
            END AS country
        FROM public.airports_raw AS source
        WHERE COALESCE(TRIM(source."AirportKey"), '') <> ''
    ) AS normalized
) AS selected
WHERE rn = 1;

INSERT INTO stg.airport_clean (airportkey, airportname, city, country)
SELECT ref.airportkey, ref.airportname, ref.city, ref.country
FROM (VALUES
    ('ANC', 'Ted Stevens Anchorage International Airport', 'Anchorage', 'United States of America'),
    ('DOH', 'Hamad International Airport', 'Doha', 'Qatar'),
    ('KIX', 'Kansai International Airport', 'Osaka', 'Japan'),
    ('KOA', 'Ellison Onizuka Kona International Airport', 'Kailua-Kona', 'United States of America'),
    ('LIH', 'Lihue Airport', 'Lihue', 'United States of America'),
    ('OGG', 'Kahului Airport', 'Kahului', 'United States of America'),
    ('PHL', 'Philadelphia International Airport', 'Philadelphia', 'United States of America')
) AS ref (airportkey, airportname, city, country)
WHERE NOT EXISTS (
    SELECT 1 FROM stg.airport_clean AS existing
    WHERE existing.airportkey = ref.airportkey
)
AND EXISTS (
    SELECT 1 FROM stg.flight_clean AS flight
    WHERE ref.airportkey IN (flight.origin_airport_key, flight.destination_airport_key)
);

INSERT INTO stg.airport_clean (airportkey, airportname, city, country)
SELECT DISTINCT used.airportkey, 'Unknown airport (inferred)', 'Unknown', 'Unknown'
FROM (
    SELECT origin_airport_key AS airportkey FROM stg.flight_clean
    UNION
    SELECT destination_airport_key FROM stg.flight_clean
) AS used
WHERE NOT EXISTS (
    SELECT 1 FROM stg.airport_clean AS existing
    WHERE existing.airportkey = used.airportkey
);

ALTER TABLE stg.airport_clean
    ADD PRIMARY KEY (airportkey);

INSERT INTO stg.quality_log (
    source_name, record_key, column_name, original_value, action_taken, reason
)
SELECT
    'public.airports_raw', TRIM(source."AirportKey"), 'AirportName',
    source."AirportName", 'FIXED', 'leading/trailing spaces trimmed'
FROM public.airports_raw AS source
WHERE source."AirportName" <> TRIM(source."AirportName")
UNION ALL
SELECT
    'public.airports_raw', TRIM(source."AirportKey"), 'City',
    COALESCE(source."City", '(NULL)'), 'DEFAULTED', 'blank city set to Unknown'
FROM public.airports_raw AS source
WHERE COALESCE(TRIM(source."City"), '') = ''
UNION ALL
SELECT
    'public.airports_raw', TRIM(source."AirportKey"), 'Country',
    COALESCE(source."Country", '(NULL)'),
    CASE WHEN COALESCE(TRIM(source."Country"), '') = '' THEN 'DEFAULTED' ELSE 'FIXED' END,
    'country standardized to ' || clean.country
FROM public.airports_raw AS source
JOIN stg.airport_clean AS clean
  ON UPPER(TRIM(source."AirportKey")) = clean.airportkey
WHERE COALESCE(TRIM(source."Country"), '') <> clean.country
UNION ALL
SELECT
    'public.airports_raw', duplicates.airportkey, 'AirportKey',
    duplicates.names, 'FIXED', 'duplicate airport code; one complete row retained'
FROM (
    SELECT UPPER(TRIM(source."AirportKey")) AS airportkey,
           STRING_AGG(TRIM(source."AirportName"), ' | ') AS names
    FROM public.airports_raw AS source
    GROUP BY UPPER(TRIM(source."AirportKey"))
    HAVING COUNT(*) > 1
) AS duplicates
UNION ALL
SELECT
    'public.airports_raw', clean.airportkey, 'AirportKey', '(missing)',
    CASE WHEN clean.airportname = 'Unknown airport (inferred)' THEN 'FLAGGED' ELSE 'ADDED' END,
    'used by flights but missing from imported airport file; supplied as ' || clean.airportname
FROM stg.airport_clean AS clean
WHERE NOT EXISTS (
    SELECT 1 FROM public.airports_raw AS source
    WHERE UPPER(TRIM(source."AirportKey")) = clean.airportkey
);

INSERT INTO stg.rejects (source_name, raw_text, reason)
SELECT
    'public.airports_raw',
    CONCAT_WS(',', source."AirportKey", source."AirportName", source."City", source."Country"),
    'missing airport key'
FROM public.airports_raw AS source
WHERE COALESCE(TRIM(source."AirportKey"), '') = '';
