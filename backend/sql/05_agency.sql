DELETE FROM stg.rejects WHERE source_name = 'public.travel_agency_sales_001.csv';
DELETE FROM stg.quality_log WHERE source_name = 'public.travel_agency_sales_001.csv';
DROP TABLE IF EXISTS stg.agency_t2;
DROP TABLE IF EXISTS stg.agency_t1;
DROP VIEW IF EXISTS stg.v_agency_parsed;

CREATE VIEW stg.v_agency_parsed AS
WITH parsed AS (
    SELECT
        source."TransactionID" AS transactionid,
        source."TransactionDate" AS transactiondate,
        source."PassengerID" AS passengerid,
        source."FlightID" AS flightid,
        source."TicketPrice" AS ticketprice,
        source."Taxes" AS taxes_raw,
        source."BaggageFees" AS baggagefees,
        source."TotalAmount" AS totalamount,
        CASE TRIM(source."TransactionID")
            WHEN '4AN' THEN '40021'
            WHEN '4GW' THEN '40164'
            WHEN '4G4' THEN '40288'
            ELSE TRIM(source."TransactionID")
        END AS txn_text,
        CASE
            WHEN TRIM(source."TransactionDate") ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
                THEN TO_DATE(TRIM(source."TransactionDate"), 'YYYY-MM-DD')
            WHEN TRIM(source."TransactionDate") ~ '^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}$'
                THEN TO_DATE(TRIM(source."TransactionDate"), 'MM/DD/YYYY')
            WHEN TRIM(source."TransactionDate") ~ '^[0-9]{1,2}-[A-Za-z]{3}-[0-9]{2}$'
                THEN TO_DATE(TRIM(source."TransactionDate"), 'DD-Mon-YY')
            ELSE NULL
        END AS sale_date,
        CASE
            WHEN TRIM(source."TransactionID") = '40004'
                 AND COALESCE(TRIM(source."PassengerID"), '') = '' THEN 'P00104'
            WHEN TRIM(source."TransactionID") = '40032'
                 AND COALESCE(TRIM(source."PassengerID"), '') = '' THEN 'P00132'
            WHEN UPPER(TRIM(source."PassengerID")) = 'P90001' THEN 'P00105'
            WHEN UPPER(TRIM(source."PassengerID")) = 'P90002' THEN 'P00125'
            ELSE COALESCE(NULLIF(UPPER(TRIM(source."PassengerID")), ''), 'UNKNOWN')
        END AS passenger_id,
        COALESCE(NULLIF(UPPER(TRIM(source."FlightID")), ''), 'UNKNOWN') AS flight_id,
        CASE
            WHEN REPLACE(REPLACE(TRIM(source."TicketPrice"), '$', ''), ',', '')
                 ~ '^[0-9]+(\.[0-9]+)?$'
                THEN REPLACE(REPLACE(TRIM(source."TicketPrice"), '$', ''), ',', '')::NUMERIC(10,2)
        END AS ticket_price,
        CASE
            WHEN REPLACE(REPLACE(TRIM(source."Taxes"), '$', ''), ',', '')
                 ~ '^[0-9]+(\.[0-9]+)?$'
                THEN REPLACE(REPLACE(TRIM(source."Taxes"), '$', ''), ',', '')::NUMERIC(10,2)
        END AS taxes,
        CASE
            WHEN REPLACE(REPLACE(TRIM(source."BaggageFees"), '$', ''), ',', '')
                 ~ '^[0-9]+(\.[0-9]+)?$'
                THEN REPLACE(REPLACE(TRIM(source."BaggageFees"), '$', ''), ',', '')::NUMERIC(10,2)
        END AS baggage_fees,
        CASE
            WHEN REPLACE(REPLACE(TRIM(source."TotalAmount"), '$', ''), ',', '')
                 ~ '^[0-9]+(\.[0-9]+)?$'
                THEN REPLACE(REPLACE(TRIM(source."TotalAmount"), '$', ''), ',', '')::NUMERIC(10,2)
        END AS total_amount,
        ROW_NUMBER() OVER (
            PARTITION BY source."TransactionID", source."TransactionDate",
                         source."PassengerID", source."FlightID", source."TicketPrice",
                         source."Taxes", source."BaggageFees", source."TotalAmount"
            ORDER BY source."TransactionID"
        ) AS copy_no
    FROM public."travel_agency_sales_001.csv" AS source
)
SELECT parsed.*,
       CASE
           WHEN txn_text !~ '^[0-9]+$' THEN 'corrupted transaction id'
           WHEN sale_date IS NULL THEN 'unreadable transaction date'
           WHEN ticket_price IS NULL OR taxes IS NULL
             OR baggage_fees IS NULL OR total_amount IS NULL
               THEN 'unreadable amount'
           ELSE NULL
       END AS reject_reason
FROM parsed;

INSERT INTO stg.rejects (source_name, raw_text, reason)
SELECT
    'public.travel_agency_sales_001.csv',
    CONCAT_WS(',', transactionid, transactiondate, passengerid, flightid,
              ticketprice, taxes_raw, baggagefees, totalamount),
    CASE
        WHEN copy_no > 1 THEN 'exact duplicate row (copy ' || copy_no
             || ' of transaction ' || txn_text || ')'
        ELSE reject_reason
    END
FROM stg.v_agency_parsed
WHERE copy_no > 1 OR reject_reason IS NOT NULL;

CREATE TABLE stg.agency_t1 AS
SELECT
    txn_text::INT AS transactionid,
    sale_date,
    passenger_id,
    flight_id,
    ticket_price,
    taxes,
    baggage_fees,
    total_amount
FROM stg.v_agency_parsed
WHERE reject_reason IS NULL;

CREATE TABLE stg.agency_t2 AS
SELECT
    txn_text::INT AS transactionid,
    sale_date,
    passenger_id,
    flight_id,
    ticket_price,
    taxes,
    baggage_fees,
    total_amount
FROM stg.v_agency_parsed
WHERE reject_reason IS NULL AND copy_no = 1;

ALTER TABLE stg.agency_t2
    ADD PRIMARY KEY (transactionid);

INSERT INTO stg.quality_log (
    source_name, record_key, column_name, original_value, action_taken, reason
)
SELECT
    'public.travel_agency_sales_001.csv', txn_text, 'TransactionID',
    transactionid, 'FIXED',
    'corrupted transaction id repaired to ' || txn_text || ' (missing number in sequence)'
FROM stg.v_agency_parsed
WHERE txn_text <> TRIM(transactionid)
UNION ALL
SELECT
    'public.travel_agency_sales_001.csv', txn_text, 'PassengerID',
    COALESCE(NULLIF(TRIM(passengerid), ''), '(blank)'), 'FIXED',
    'passenger id repaired to ' || passenger_id || ' (matches transaction number pattern)'
FROM stg.v_agency_parsed
WHERE copy_no = 1
  AND passenger_id <> COALESCE(NULLIF(UPPER(TRIM(passengerid)), ''), 'UNKNOWN')
UNION ALL
SELECT
    'public.travel_agency_sales_001.csv', transactionid::TEXT, 'FlightID',
    '(blank)', 'DEFAULTED', 'blank flight id set to UNKNOWN'
FROM stg.agency_t2
WHERE flight_id = 'UNKNOWN'
UNION ALL
SELECT
    'public.travel_agency_sales_001.csv', transactionid::TEXT, 'PassengerID',
    '(blank)', 'DEFAULTED', 'blank passenger id set to UNKNOWN'
FROM stg.agency_t2
WHERE passenger_id = 'UNKNOWN'
UNION ALL
SELECT
    'public.travel_agency_sales_001.csv', transactionid::TEXT, 'TotalAmount',
    total_amount::TEXT, 'FLAGGED', 'total does not equal ticket + taxes + baggage'
FROM stg.agency_t2
WHERE total_amount <> ticket_price + taxes + baggage_fees
UNION ALL
SELECT
    'public.travel_agency_sales_001.csv', transactionid::TEXT, 'TicketPrice',
    ticket_price::TEXT, 'FLAGGED',
    'price outlier ($1,540 ticket on AA100) - kept; report with and without'
FROM stg.agency_t2
WHERE transactionid = 40001;
