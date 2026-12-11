-- Read-only export of live PostgreSQL view definitions, retrieved 2026-12-11.
-- Definitions come from pg_get_viewdef; they are the database-stored SELECT logic,
-- reconstructed by PostgreSQL (not the original authoring/migration text).
--
-- Inspection snapshot only; do not run as a migration. This does not include
-- physical table DDL, table data, ETL/load statements, grants, ownership, or RLS.
-- Silver/Gold table transformation scripts are not stored in PostgreSQL catalogs.

-- Live object: stg.v_agency_parsed; owner: postgres
CREATE VIEW "stg"."v_agency_parsed" AS
 SELECT transactionid,
    transactiondate,
    passengerid,
    flightid,
    ticketprice,
    taxes_raw,
    baggagefees,
    totalamount,
    txn_text,
    sale_date,
    passenger_id,
    flight_id,
    ticket_price,
    taxes,
    baggage_fees,
    total_amount,
    copy_no,
        CASE
            WHEN txn_text !~ '^[0-9]+$'::text THEN 'corrupted transaction id'::text
            WHEN sale_date IS NULL THEN 'unreadable transaction date'::text
            WHEN ticket_price IS NULL OR taxes IS NULL OR baggage_fees IS NULL OR total_amount IS NULL THEN 'unreadable amount'::text
            ELSE NULL::text
        END AS reject_reason
   FROM ( SELECT agr.transactionid,
            agr.transactiondate,
            agr.passengerid,
            agr.flightid,
            agr.ticketprice,
            agr.taxes AS taxes_raw,
            agr.baggagefees,
            agr.totalamount,
                CASE TRIM(BOTH FROM agr.transactionid)
                    WHEN '4AN'::text THEN '40021'::text
                    WHEN '4GW'::text THEN '40164'::text
                    WHEN '4G4'::text THEN '40288'::text
                    ELSE TRIM(BOTH FROM agr.transactionid)
                END AS txn_text,
                CASE
                    WHEN TRIM(BOTH FROM agr.transactiondate) ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'::text THEN to_date(TRIM(BOTH FROM agr.transactiondate), 'YYYY-MM-DD'::text)
                    WHEN TRIM(BOTH FROM agr.transactiondate) ~ '^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}$'::text THEN to_date(TRIM(BOTH FROM agr.transactiondate), 'MM/DD/YYYY'::text)
                    WHEN TRIM(BOTH FROM agr.transactiondate) ~ '^[0-9]{1,2}-[A-Za-z]{3}-[0-9]{2}$'::text THEN to_date(TRIM(BOTH FROM agr.transactiondate), 'DD-Mon-YY'::text)
                    ELSE NULL::date
                END AS sale_date,
                CASE
                    WHEN TRIM(BOTH FROM agr.transactionid) = '40004'::text AND COALESCE(TRIM(BOTH FROM agr.passengerid), ''::text) = ''::text THEN 'P00104'::text
                    WHEN TRIM(BOTH FROM agr.transactionid) = '40032'::text AND COALESCE(TRIM(BOTH FROM agr.passengerid), ''::text) = ''::text THEN 'P00132'::text
                    WHEN upper(TRIM(BOTH FROM agr.passengerid)) = 'P90001'::text THEN 'P00105'::text
                    WHEN upper(TRIM(BOTH FROM agr.passengerid)) = 'P90002'::text THEN 'P00125'::text
                    ELSE COALESCE(NULLIF(upper(TRIM(BOTH FROM agr.passengerid)), ''::text), 'UNKNOWN'::text)
                END AS passenger_id,
            COALESCE(NULLIF(upper(TRIM(BOTH FROM agr.flightid)), ''::text), 'UNKNOWN'::text) AS flight_id,
                CASE
                    WHEN replace(replace(TRIM(BOTH FROM agr.ticketprice), '$'::text, ''::text), ','::text, ''::text) ~ '^[0-9]+(\.[0-9]+)?$'::text THEN replace(replace(TRIM(BOTH FROM agr.ticketprice), '$'::text, ''::text), ','::text, ''::text)::numeric(10,2)
                    ELSE NULL::numeric
                END AS ticket_price,
                CASE
                    WHEN replace(replace(TRIM(BOTH FROM agr.taxes), '$'::text, ''::text), ','::text, ''::text) ~ '^[0-9]+(\.[0-9]+)?$'::text THEN replace(replace(TRIM(BOTH FROM agr.taxes), '$'::text, ''::text), ','::text, ''::text)::numeric(10,2)
                    ELSE NULL::numeric
                END AS taxes,
                CASE
                    WHEN replace(replace(TRIM(BOTH FROM agr.baggagefees), '$'::text, ''::text), ','::text, ''::text) ~ '^[0-9]+(\.[0-9]+)?$'::text THEN replace(replace(TRIM(BOTH FROM agr.baggagefees), '$'::text, ''::text), ','::text, ''::text)::numeric(10,2)
                    ELSE NULL::numeric
                END AS baggage_fees,
                CASE
                    WHEN replace(replace(TRIM(BOTH FROM agr.totalamount), '$'::text, ''::text), ','::text, ''::text) ~ '^[0-9]+(\.[0-9]+)?$'::text THEN replace(replace(TRIM(BOTH FROM agr.totalamount), '$'::text, ''::text), ','::text, ''::text)::numeric(10,2)
                    ELSE NULL::numeric
                END AS total_amount,
            row_number() OVER (PARTITION BY agr.transactionid, agr.transactiondate, agr.passengerid, agr.flightid, agr.ticketprice, agr.taxes, agr.baggagefees, agr.totalamount ORDER BY agr.transactionid) AS copy_no
           FROM stg.agency_raw agr) p;

-- Live object: stg.v_passenger_parsed; owner: postgres
CREATE VIEW "stg"."v_passenger_parsed" AS
 SELECT lineno,
    line,
    field_count,
    passengerkey AS raw_key,
        CASE
            WHEN field_count <> 4 THEN NULL::text
            WHEN TRIM(BOTH FROM passengerkey) = 'P1L1592'::text THEN 'P1592'::text
            WHEN TRIM(BOTH FROM passengerkey) = 'P1VII-1798'::text THEN 'P1798'::text
            WHEN TRIM(BOTH FROM passengerkey) = 'P1P1937'::text THEN 'P1937'::text
            WHEN TRIM(BOTH FROM passengerkey) = 'P2Note: 2758'::text THEN 'P2758'::text
            WHEN TRIM(BOTH FROM passengerkey) ~ '^P[0-9]+$'::text THEN 'P'::text || SUBSTRING(TRIM(BOTH FROM passengerkey) FROM 2)::integer::text
            ELSE NULL::text
        END AS passenger_key,
    TRIM(BOTH FROM fullname) AS full_name,
        CASE
            WHEN TRIM(BOTH FROM passengerkey) ~ '^P0[0-9]+$'::text THEN lower(regexp_replace(TRIM(BOTH FROM fullname), '\s+'::text, '.'::text, 'g'::text)) || '@example.com'::text
            WHEN lower(TRIM(BOTH FROM email)) ~ '^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$'::text THEN lower(TRIM(BOTH FROM email))
            ELSE NULL::text
        END AS email,
    email AS raw_email,
    COALESCE(initcap(NULLIF(TRIM(BOTH FROM loyaltystatus), ''::text)), 'Unknown'::text) AS loyalty,
    fullname,
    loyaltystatus
   FROM ( SELECT pas.lineno,
            pas.line,
            array_length(string_to_array(pas.line, ','::text), 1) AS field_count,
            split_part(pas.line, ','::text, 1) AS passengerkey,
            split_part(pas.line, ','::text, 2) AS fullname,
            split_part(pas.line, ','::text, 3) AS email,
            split_part(pas.line, ','::text, 4) AS loyaltystatus
           FROM stg.passengers_raw pas
          WHERE COALESCE(TRIM(BOTH FROM pas.line), ''::text) <> ''::text) s;

-- Live object: mart.base_sale_status; owner: postgres
CREATE VIEW "mart"."base_sale_status" AS
 SELECT l.link_type,
    l.link_order,
    s.sales_sk,
    ch.channel_name AS sales_channel,
    s.transactionid,
    ds.fulldate AS sale_date,
    s.source_passenger_id,
    s.passenger_sk,
    p.loyalty,
    f.flight_key,
    s.ticket_price,
    s.total_amount,
    st.status_sk,
    st.status_code,
    st.status_name,
    st.sort_order,
    df.fulldate AS flight_date,
        CASE l.link_order
            WHEN 1 THEN s.official_delay_minutes
            ELSE s.est_delay_minutes
        END AS delay_minutes
   FROM dw.fact_sales s
     CROSS JOIN ( VALUES (1,'Official (same-day)'::text), (2,'Estimate (next flight)'::text)) l(link_order, link_type)
     JOIN dw.dim_sales_channel ch ON ch.channel_sk = s.channel_sk
     JOIN dw.dimdate ds ON ds.datekey = s.sale_datekey
     JOIN dw.dim_passenger p ON p.passenger_sk = s.passenger_sk
     JOIN dw.dim_flight f ON f.flight_sk = s.flight_sk
     JOIN dw.dim_flight_status st ON st.status_sk =
        CASE l.link_order
            WHEN 1 THEN s.official_status_sk
            ELSE s.est_status_sk
        END
     LEFT JOIN dw.dimdate df ON df.datekey =
        CASE l.link_order
            WHEN 1 THEN s.official_flight_datekey
            ELSE s.est_flight_datekey
        END;

-- Live object: mart.q1_flight_revenue_vs_disruption; owner: postgres
CREATE VIEW "mart"."q1_flight_revenue_vs_disruption" AS
 WITH sales_per_flight AS (
         SELECT s.flight_sk,
            count(*) AS sales,
            sum(s.ticket_price) AS ticket_revenue,
            sum(s.total_amount) AS total_amount
           FROM dw.fact_sales s
          GROUP BY s.flight_sk
        ), events_per_flight AS (
         SELECT e.flight_sk,
            count(*) AS events,
            count(*) FILTER (WHERE e.status_sk = 1) AS on_time_events,
            count(*) FILTER (WHERE e.is_delayed) AS delayed_events,
            count(*) FILTER (WHERE e.is_cancelled) AS cancelled_events,
            sum(e.delay_minutes) AS total_delay_minutes
           FROM dw.fact_flight_status e
          GROUP BY e.flight_sk
        )
 SELECT f.flight_key,
    al.airline_name,
    f.route,
    COALESCE(sp.sales, 0::bigint) AS sales,
    COALESCE(sp.ticket_revenue, 0::numeric) AS ticket_revenue,
    COALESCE(sp.total_amount, 0::numeric) AS total_amount_incl_taxes_fees,
    COALESCE(ep.events, 0::bigint) AS events,
    COALESCE(ep.on_time_events, 0::bigint) AS on_time_events,
    COALESCE(ep.delayed_events, 0::bigint) AS delayed_events,
    COALESCE(ep.cancelled_events, 0::bigint) AS cancelled_events,
    round(100.0 * (COALESCE(ep.delayed_events, 0::bigint) + COALESCE(ep.cancelled_events, 0::bigint))::numeric / NULLIF(ep.events, 0)::numeric, 2) AS disruption_rate_pct,
    COALESCE(ep.total_delay_minutes, 0::bigint) AS total_delay_minutes
   FROM dw.dim_flight f
     JOIN dw.dim_airline al ON al.airline_sk = f.airline_sk
     LEFT JOIN sales_per_flight sp ON sp.flight_sk = f.flight_sk
     LEFT JOIN events_per_flight ep ON ep.flight_sk = f.flight_sk
  WHERE sp.flight_sk IS NOT NULL OR ep.flight_sk IS NOT NULL;

-- Live object: mart.q1_flight_status_events; owner: postgres
CREATE VIEW "mart"."q1_flight_status_events" AS
 SELECT st.status_name,
    count(e.event_sk) AS events,
    round(100.0 * count(e.event_sk)::numeric / NULLIF(sum(count(e.event_sk)) OVER (), 0::numeric), 2) AS pct_of_events,
    COALESCE(sum(e.delay_minutes), 0::bigint) AS total_delay_minutes,
    round(avg(e.delay_minutes), 1) AS avg_delay_minutes,
    count(DISTINCT e.flight_sk) AS flights_affected,
    st.sort_order
   FROM dw.dim_flight_status st
     LEFT JOIN dw.fact_flight_status e ON e.status_sk = st.status_sk
  WHERE st.status_sk <> 0
  GROUP BY st.status_name, st.sort_order
  ORDER BY st.sort_order;

-- Live object: mart.q1_revenue_by_status; owner: postgres
CREATE VIEW "mart"."q1_revenue_by_status" AS
 SELECT l.link_type,
    st.status_name,
    count(b.sales_sk) AS sales,
    COALESCE(sum(b.ticket_price), 0::numeric) AS ticket_revenue,
    round(100.0 * COALESCE(sum(b.ticket_price), 0::numeric) / NULLIF(sum(sum(b.ticket_price)) OVER (PARTITION BY l.link_type), 0::numeric), 2) AS pct_of_ticket_revenue,
    round(avg(b.ticket_price), 2) AS avg_ticket_price,
    COALESCE(sum(b.total_amount), 0::numeric) AS total_amount_incl_taxes_fees,
    l.link_order,
    st.sort_order
   FROM ( VALUES (1,'Official (same-day)'::text), (2,'Estimate (next flight)'::text)) l(link_order, link_type)
     CROSS JOIN dw.dim_flight_status st
     LEFT JOIN mart.base_sale_status b ON b.link_order = l.link_order AND b.status_sk = st.status_sk
  GROUP BY l.link_type, l.link_order, st.status_name, st.sort_order
  ORDER BY l.link_order, st.sort_order;

-- Live object: mart.q1_revenue_by_status_channel; owner: postgres
CREATE VIEW "mart"."q1_revenue_by_status_channel" AS
 SELECT l.link_type,
    ch.channel_name AS sales_channel,
    st.status_name,
    count(b.sales_sk) AS sales,
    COALESCE(sum(b.ticket_price), 0::numeric) AS ticket_revenue,
    round(100.0 * COALESCE(sum(b.ticket_price), 0::numeric) / NULLIF(sum(sum(b.ticket_price)) OVER (PARTITION BY l.link_type, ch.channel_name), 0::numeric), 2) AS pct_of_channel_ticket_revenue,
    COALESCE(sum(b.total_amount), 0::numeric) AS total_amount_incl_taxes_fees,
    l.link_order,
    ch.channel_sk,
    st.sort_order
   FROM ( VALUES (1,'Official (same-day)'::text), (2,'Estimate (next flight)'::text)) l(link_order, link_type)
     CROSS JOIN ( SELECT dim_sales_channel.channel_sk,
            dim_sales_channel.channel_name
           FROM dw.dim_sales_channel
          WHERE dim_sales_channel.channel_sk <> 0) ch
     CROSS JOIN dw.dim_flight_status st
     LEFT JOIN mart.base_sale_status b ON b.link_order = l.link_order AND b.sales_channel = ch.channel_name AND b.status_sk = st.status_sk
  GROUP BY l.link_type, l.link_order, ch.channel_name, ch.channel_sk, st.status_name, st.sort_order
  ORDER BY l.link_order, ch.channel_sk, st.sort_order;

-- Live object: mart.q2_loyalty_by_status; owner: postgres
CREATE VIEW "mart"."q2_loyalty_by_status" AS
 SELECT l.link_type,
    t.loyalty,
    st.status_name,
    count(b.sales_sk) AS sales,
    COALESCE(sum(b.ticket_price), 0::numeric) AS ticket_revenue,
    round(100.0 * COALESCE(sum(b.ticket_price), 0::numeric) / NULLIF(sum(sum(b.ticket_price)) OVER (PARTITION BY l.link_type, t.loyalty), 0::numeric), 2) AS pct_of_tier_ticket_revenue,
    l.link_order,
    t.tier_order,
    st.sort_order
   FROM ( VALUES (1,'Official (same-day)'::text), (2,'Estimate (next flight)'::text)) l(link_order, link_type)
     CROSS JOIN ( SELECT dim_passenger.loyalty,
                CASE dim_passenger.loyalty
                    WHEN 'Platinum'::text THEN 1
                    WHEN 'Gold'::text THEN 2
                    WHEN 'Silver'::text THEN 3
                    WHEN 'Bronze'::text THEN 4
                    ELSE 5
                END AS tier_order
           FROM dw.dim_passenger
          WHERE dim_passenger.passenger_sk <> 0
          GROUP BY dim_passenger.loyalty) t
     CROSS JOIN dw.dim_flight_status st
     LEFT JOIN mart.base_sale_status b ON b.link_order = l.link_order AND b.loyalty = t.loyalty AND b.status_sk = st.status_sk AND b.passenger_sk <> 0
  GROUP BY l.link_type, l.link_order, t.loyalty, t.tier_order, st.status_name, st.sort_order
  ORDER BY l.link_order, t.tier_order, st.sort_order;

-- Live object: mart.q2_loyalty_coverage; owner: postgres
CREATE VIEW "mart"."q2_loyalty_coverage" AS
 SELECT g.passenger_group,
    count(s.sales_sk) AS sales,
    COALESCE(sum(s.ticket_price), 0::numeric) AS ticket_revenue,
    round(100.0 * count(s.sales_sk)::numeric / NULLIF(sum(count(s.sales_sk)) OVER (), 0::numeric), 2) AS pct_of_sales
   FROM ( VALUES (1,'Known passenger with loyalty tier'::text,false), (2,'Unknown passenger (not in passenger list)'::text,true)) g(group_order, passenger_group, is_unknown)
     LEFT JOIN dw.fact_sales s ON (s.passenger_sk = 0) = g.is_unknown
  GROUP BY g.group_order, g.passenger_group
  ORDER BY g.group_order;

-- Live object: mart.q3_purchases_per_passenger; owner: postgres
CREATE VIEW "mart"."q3_purchases_per_passenger" AS
 SELECT purchases AS purchases_per_passenger,
    count(*) AS passengers
   FROM ( SELECT fact_sales.source_passenger_id,
            count(*) AS purchases
           FROM dw.fact_sales
          GROUP BY fact_sales.source_passenger_id) x
  GROUP BY purchases
  ORDER BY purchases;

-- Live object: mart.q3_return_after_status; owner: postgres
CREATE VIEW "mart"."q3_return_after_status" AS
 WITH experience AS (
         SELECT b.link_order,
            b.status_sk,
            b.source_passenger_id,
            (EXISTS ( SELECT 1
                   FROM dw.fact_sales later
                     JOIN dw.dimdate dl ON dl.datekey = later.sale_datekey
                  WHERE later.source_passenger_id = b.source_passenger_id AND dl.fulldate > b.flight_date)) AS bought_again
           FROM mart.base_sale_status b
          WHERE b.status_sk <> 0
        )
 SELECT l.link_type,
    st.status_name AS status_experienced,
    count(DISTINCT e.source_passenger_id) AS passengers,
    count(DISTINCT e.source_passenger_id) FILTER (WHERE e.bought_again) AS passengers_who_bought_again,
    round(100.0 * count(DISTINCT e.source_passenger_id) FILTER (WHERE e.bought_again)::numeric / NULLIF(count(DISTINCT e.source_passenger_id), 0)::numeric, 2) AS return_rate_pct,
    l.link_order,
    st.sort_order
   FROM ( VALUES (1,'Official (same-day)'::text), (2,'Estimate (next flight)'::text)) l(link_order, link_type)
     CROSS JOIN dw.dim_flight_status st
     LEFT JOIN experience e ON e.link_order = l.link_order AND e.status_sk = st.status_sk
  WHERE st.status_sk <> 0
  GROUP BY l.link_type, l.link_order, st.status_name, st.sort_order
  ORDER BY l.link_order, st.sort_order;

-- Live object: mart.api_dashboard_flight_status_summary; owner: postgres
CREATE VIEW "mart"."api_dashboard_flight_status_summary" AS
 SELECT count(*) AS events,
    count(*) FILTER (WHERE is_delayed) AS delayed,
    count(*) FILTER (WHERE is_cancelled) AS cancelled,
    COALESCE(sum(delay_minutes) FILTER (WHERE is_delayed), 0::bigint) AS delay_minutes
   FROM dw.fact_flight_status;

-- Live object: mart.api_dashboard_quality_summary; owner: postgres
CREATE VIEW "mart"."api_dashboard_quality_summary" AS
 SELECT ( SELECT count(*) AS count
           FROM stg.rejects) AS rejected_rows,
    ( SELECT count(*) AS count
           FROM stg.quality_log) AS logged_changes;

-- Live object: mart.api_dashboard_revenue_by_status; owner: postgres
CREATE VIEW "mart"."api_dashboard_revenue_by_status" AS
 SELECT status_name,
    sales,
    ticket_revenue,
    pct_of_ticket_revenue
   FROM mart.q1_revenue_by_status
  WHERE link_order = 1
  ORDER BY sort_order;

-- Live object: mart.api_dashboard_sales_summary; owner: postgres
CREATE VIEW "mart"."api_dashboard_sales_summary" AS
 SELECT count(*) AS transactions,
    COALESCE(sum(ticket_price), 0::numeric) AS ticket_revenue,
    COALESCE(sum(total_amount), 0::numeric) AS total_amount
   FROM dw.fact_sales;
