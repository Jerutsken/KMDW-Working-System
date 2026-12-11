DELETE FROM stg.rejects WHERE source_name = 'public.factairlinesales_source1_corporate_raw';
DELETE FROM stg.quality_log WHERE source_name = 'public.factairlinesales_source1_corporate_raw';
DROP TABLE IF EXISTS stg.corporate_t2;
DROP TABLE IF EXISTS stg.corporate_t1;

INSERT INTO stg.rejects (source_name, raw_text, reason)
SELECT
    'public.factairlinesales_source1_corporate_raw',
    CONCAT_WS(',', source.transactionid, source.datekey, source.passengerkey,
              source.flightkey, source.ticketprice, source.taxes,
              source.baggagefees, source.totalamount),
    CASE
        WHEN source.transactionid IS NULL THEN 'missing transaction id'
        ELSE 'unreadable date key'
    END
FROM public.factairlinesales_source1_corporate_raw AS source
WHERE source.transactionid IS NULL
   OR COALESCE(source.datekey::TEXT, '')
      !~ '^20[0-9]{2}(0[1-9]|1[0-2])(0[1-9]|[12][0-9]|3[01])$';

CREATE TABLE stg.corporate_t1 AS
SELECT
    source.transactionid,
    TO_CHAR(TO_DATE(source.datekey::TEXT, 'YYYYMMDD'), 'MM/DD/YYYY') AS datekey,
    TO_DATE(source.datekey::TEXT, 'YYYYMMDD') AS saledate,
    COALESCE(NULLIF(UPPER(TRIM(source.passengerkey)), ''), 'UNKNOWN') AS passengerkey,
    COALESCE(NULLIF(UPPER(TRIM(source.flightkey)), ''), 'UNKNOWN') AS flightkey,
    source.ticketprice::NUMERIC(10,2) AS ticketprice,
    source.taxes::NUMERIC(10,2) AS taxes,
    source.baggagefees::NUMERIC(10,2) AS baggagefees,
    source.totalamount::NUMERIC(10,2) AS totalamountsource,
    (
        COALESCE(source.ticketprice, 0)
        + COALESCE(source.taxes, 0)
        + COALESCE(source.baggagefees, 0)
    )::NUMERIC(10,2) AS totalamount
FROM public.factairlinesales_source1_corporate_raw AS source
WHERE source.transactionid IS NOT NULL
  AND COALESCE(source.datekey::TEXT, '')
      ~ '^20[0-9]{2}(0[1-9]|1[0-2])(0[1-9]|[12][0-9]|3[01])$';

CREATE TABLE stg.corporate_t2 AS
SELECT transactionid, datekey, saledate, passengerkey, flightkey,
       ticketprice, taxes, baggagefees, totalamount
FROM (
    SELECT corporate_t1.*,
           ROW_NUMBER() OVER (
               PARTITION BY transactionid ORDER BY saledate
           ) AS rn
    FROM stg.corporate_t1 AS corporate_t1
) AS ordered
WHERE rn = 1;

ALTER TABLE stg.corporate_t2
    ADD PRIMARY KEY (transactionid);

INSERT INTO stg.quality_log (
    source_name, record_key, column_name, original_value, action_taken, reason
)
SELECT
    'public.factairlinesales_source1_corporate_raw',
    transactionid::TEXT, 'totalamount', totalamountsource::TEXT, 'FIXED',
    'total recalculated as ticketprice + taxes + baggagefees = ' || totalamount::TEXT
FROM stg.corporate_t1
WHERE totalamount <> COALESCE(totalamountsource, -1)
UNION ALL
SELECT
    'public.factairlinesales_source1_corporate_raw',
    transactionid::TEXT, 'passengerkey', '(blank)', 'DEFAULTED',
    'blank passenger id set to UNKNOWN'
FROM stg.corporate_t2
WHERE passengerkey = 'UNKNOWN'
UNION ALL
SELECT
    'public.factairlinesales_source1_corporate_raw',
    transactionid::TEXT, 'flightkey', '(blank)', 'DEFAULTED',
    'blank flight id set to UNKNOWN'
FROM stg.corporate_t2
WHERE flightkey = 'UNKNOWN';
