DROP TABLE IF EXISTS dw.fact_sales CASCADE;
DROP TABLE IF EXISTS dw.fact_flight_status CASCADE;

CREATE TABLE dw.fact_sales (
    sales_sk BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    channel_sk INT NOT NULL REFERENCES dw.dim_sales_channel (channel_sk),
    sale_datekey INT NOT NULL REFERENCES dw.dimdate (datekey),
    passenger_sk INT NOT NULL REFERENCES dw.dim_passenger (passenger_sk),
    flight_sk INT NOT NULL REFERENCES dw.dim_flight (flight_sk),
    transactionid INT NOT NULL,
    source_passenger_id TEXT NOT NULL,
    ticket_price NUMERIC(12,2) NOT NULL,
    taxes NUMERIC(12,2) NOT NULL,
    baggage_fees NUMERIC(12,2) NOT NULL,
    total_amount NUMERIC(12,2) NOT NULL,
    official_status_sk INT NOT NULL DEFAULT 0 REFERENCES dw.dim_flight_status (status_sk),
    official_match_method TEXT NOT NULL DEFAULT 'NONE'
        CHECK (official_match_method IN ('SAME_DAY', 'NONE')),
    official_flight_datekey INT REFERENCES dw.dimdate (datekey),
    official_event_id TEXT,
    official_delay_minutes INT,
    est_status_sk INT NOT NULL DEFAULT 0 REFERENCES dw.dim_flight_status (status_sk),
    est_match_method TEXT NOT NULL DEFAULT 'NONE'
        CHECK (est_match_method IN ('SAME_DAY', 'NEXT_FLIGHT', 'NONE')),
    est_flight_datekey INT REFERENCES dw.dimdate (datekey),
    est_event_id TEXT,
    est_delay_minutes INT,
    est_days_sale_to_fly INT,
    CONSTRAINT uq_fact_sales_transaction UNIQUE (channel_sk, transactionid)
);

INSERT INTO dw.fact_sales (
    channel_sk, sale_datekey, passenger_sk, flight_sk, transactionid,
    source_passenger_id, ticket_price, taxes, baggage_fees, total_amount
)
SELECT
    channel.channel_sk,
    TO_CHAR(sales.sale_date, 'YYYYMMDD')::INT,
    COALESCE(passenger.passenger_sk, 0),
    COALESCE(flight.flight_sk, 0),
    sales.transactionid,
    sales.passenger_id,
    COALESCE(sales.ticket_price, 0),
    COALESCE(sales.taxes, 0),
    COALESCE(sales.baggage_fees, 0),
    COALESCE(sales.total_amount, 0)
FROM (
    SELECT 'Agency' AS channel_name, transactionid, sale_date, passenger_id,
           flight_id, ticket_price, taxes, baggage_fees, total_amount
    FROM stg.agency_t2
    UNION ALL
    SELECT 'Corporate', transactionid, saledate, passengerkey, flightkey,
           ticketprice, taxes, baggagefees, totalamount
    FROM stg.corporate_t2
) AS sales
JOIN dw.dim_sales_channel AS channel
  ON channel.channel_name = sales.channel_name
LEFT JOIN dw.dim_passenger AS passenger
  ON passenger.passengerkey = sales.passenger_id
LEFT JOIN dw.dim_flight AS flight
  ON flight.flight_key = sales.flight_id
ORDER BY channel.channel_sk, sales.transactionid;

CREATE INDEX ix_fact_sales_flight_date
    ON dw.fact_sales (flight_sk, sale_datekey);

CREATE TABLE dw.fact_flight_status (
    event_sk BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    flight_sk INT NOT NULL REFERENCES dw.dim_flight (flight_sk),
    flight_datekey INT NOT NULL REFERENCES dw.dimdate (datekey),
    status_sk INT NOT NULL REFERENCES dw.dim_flight_status (status_sk),
    event_id TEXT NOT NULL,
    delay_minutes INT NOT NULL,
    is_delayed BOOLEAN NOT NULL,
    is_cancelled BOOLEAN NOT NULL,
    update_time TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_fact_flight_status_event UNIQUE (event_id)
);

INSERT INTO dw.fact_flight_status (
    flight_sk, flight_datekey, status_sk, event_id,
    delay_minutes, is_delayed, is_cancelled, update_time
)
SELECT
    COALESCE(flight.flight_sk, 0),
    TO_CHAR(events.flight_date, 'YYYYMMDD')::INT,
    status.status_sk,
    events.event_id,
    COALESCE(events.delay_minutes, 0),
    status.status_code = 'DELAYED',
    status.status_code = 'CANCELLED',
    events.update_time
FROM (
    SELECT DISTINCT ON (event_id) *
    FROM stg.kafka_status_clean
    ORDER BY event_id, update_time DESC
) AS events
JOIN dw.dim_flight_status AS status
  ON status.status_name = events.status
LEFT JOIN dw.dim_flight AS flight
  ON flight.flight_key = events.flight_id
ORDER BY events.update_time, events.event_id;

CREATE INDEX ix_fact_flight_status_flight_date
    ON dw.fact_flight_status (flight_sk, flight_datekey, update_time);
