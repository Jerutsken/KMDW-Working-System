CREATE OR REPLACE VIEW mart.base_sale_status AS
SELECT
    link.link_type,
    link.link_order,
    sales.sales_sk,
    channel.channel_name AS sales_channel,
    sales.transactionid,
    sale_date.fulldate AS sale_date,
    sales.source_passenger_id,
    sales.passenger_sk,
    passenger.loyalty,
    flight.flight_key,
    sales.ticket_price,
    sales.total_amount,
    status.status_sk,
    status.status_code,
    status.status_name,
    status.sort_order,
    flight_date.fulldate AS flight_date,
    CASE link.link_order
        WHEN 1 THEN sales.official_delay_minutes
        ELSE sales.est_delay_minutes
    END AS delay_minutes
FROM dw.fact_sales AS sales
CROSS JOIN (VALUES
    (1, 'Official (same-day)'::TEXT),
    (2, 'Estimate (next flight)'::TEXT)
) AS link (link_order, link_type)
JOIN dw.dim_sales_channel AS channel
  ON channel.channel_sk = sales.channel_sk
JOIN dw.dimdate AS sale_date
  ON sale_date.datekey = sales.sale_datekey
JOIN dw.dim_passenger AS passenger
  ON passenger.passenger_sk = sales.passenger_sk
JOIN dw.dim_flight AS flight
  ON flight.flight_sk = sales.flight_sk
JOIN dw.dim_flight_status AS status
  ON status.status_sk = CASE link.link_order
      WHEN 1 THEN sales.official_status_sk
      ELSE sales.est_status_sk
  END
LEFT JOIN dw.dimdate AS flight_date
  ON flight_date.datekey = CASE link.link_order
      WHEN 1 THEN sales.official_flight_datekey
      ELSE sales.est_flight_datekey
  END;

CREATE OR REPLACE VIEW mart.q1_revenue_by_status AS
SELECT
    link.link_type,
    status.status_name,
    COUNT(base.sales_sk) AS sales,
    COALESCE(SUM(base.ticket_price), 0) AS ticket_revenue,
    ROUND(
        100.0 * COALESCE(SUM(base.ticket_price), 0)
        / NULLIF(SUM(SUM(base.ticket_price)) OVER (PARTITION BY link.link_type), 0),
        2
    ) AS pct_of_ticket_revenue,
    ROUND(AVG(base.ticket_price), 2) AS avg_ticket_price,
    COALESCE(SUM(base.total_amount), 0) AS total_amount_incl_taxes_fees,
    link.link_order,
    status.sort_order
FROM (VALUES
    (1, 'Official (same-day)'::TEXT),
    (2, 'Estimate (next flight)'::TEXT)
) AS link (link_order, link_type)
CROSS JOIN dw.dim_flight_status AS status
LEFT JOIN mart.base_sale_status AS base
  ON base.link_order = link.link_order
 AND base.status_sk = status.status_sk
GROUP BY link.link_type, link.link_order, status.status_name, status.sort_order
ORDER BY link.link_order, status.sort_order;

CREATE OR REPLACE VIEW mart.q1_revenue_by_status_channel AS
SELECT
    link.link_type,
    channel.channel_name AS sales_channel,
    status.status_name,
    COUNT(base.sales_sk) AS sales,
    COALESCE(SUM(base.ticket_price), 0) AS ticket_revenue,
    ROUND(
        100.0 * COALESCE(SUM(base.ticket_price), 0)
        / NULLIF(
            SUM(SUM(base.ticket_price)) OVER (
                PARTITION BY link.link_type, channel.channel_name
            ),
            0
        ),
        2
    ) AS pct_of_channel_ticket_revenue,
    COALESCE(SUM(base.total_amount), 0) AS total_amount_incl_taxes_fees,
    link.link_order,
    channel.channel_sk,
    status.sort_order
FROM (VALUES
    (1, 'Official (same-day)'::TEXT),
    (2, 'Estimate (next flight)'::TEXT)
) AS link (link_order, link_type)
CROSS JOIN (
    SELECT channel_sk, channel_name
    FROM dw.dim_sales_channel
    WHERE channel_sk <> 0
) AS channel
CROSS JOIN dw.dim_flight_status AS status
LEFT JOIN mart.base_sale_status AS base
  ON base.link_order = link.link_order
 AND base.sales_channel = channel.channel_name
 AND base.status_sk = status.status_sk
GROUP BY
    link.link_type, link.link_order, channel.channel_name,
    channel.channel_sk, status.status_name, status.sort_order
ORDER BY link.link_order, channel.channel_sk, status.sort_order;

CREATE OR REPLACE VIEW mart.q1_flight_status_events AS
SELECT
    status.status_name,
    COUNT(event.event_sk) AS events,
    ROUND(
        100.0 * COUNT(event.event_sk)
        / NULLIF(SUM(COUNT(event.event_sk)) OVER (), 0),
        2
    ) AS pct_of_events,
    COALESCE(SUM(event.delay_minutes), 0) AS total_delay_minutes,
    ROUND(AVG(event.delay_minutes), 1) AS avg_delay_minutes,
    COUNT(DISTINCT event.flight_sk) AS flights_affected,
    status.sort_order
FROM dw.dim_flight_status AS status
LEFT JOIN dw.fact_flight_status AS event
  ON event.status_sk = status.status_sk
WHERE status.status_sk <> 0
GROUP BY status.status_name, status.sort_order
ORDER BY status.sort_order;

CREATE OR REPLACE VIEW mart.q1_flight_revenue_vs_disruption AS
WITH sales_per_flight AS (
    SELECT
        flight_sk,
        COUNT(*) AS sales,
        SUM(ticket_price) AS ticket_revenue,
        SUM(total_amount) AS total_amount
    FROM dw.fact_sales
    GROUP BY flight_sk
),
events_per_flight AS (
    SELECT
        flight_sk,
        COUNT(*) AS events,
        COUNT(*) FILTER (WHERE status_sk = 1) AS on_time_events,
        COUNT(*) FILTER (WHERE is_delayed) AS delayed_events,
        COUNT(*) FILTER (WHERE is_cancelled) AS cancelled_events,
        SUM(delay_minutes) AS total_delay_minutes
    FROM dw.fact_flight_status
    GROUP BY flight_sk
)
SELECT
    flight.flight_key,
    airline.airline_name,
    flight.route,
    COALESCE(sales.sales, 0) AS sales,
    COALESCE(sales.ticket_revenue, 0) AS ticket_revenue,
    COALESCE(sales.total_amount, 0) AS total_amount_incl_taxes_fees,
    COALESCE(events.events, 0) AS events,
    COALESCE(events.on_time_events, 0) AS on_time_events,
    COALESCE(events.delayed_events, 0) AS delayed_events,
    COALESCE(events.cancelled_events, 0) AS cancelled_events,
    ROUND(
        100.0 * (
            COALESCE(events.delayed_events, 0)
            + COALESCE(events.cancelled_events, 0)
        ) / NULLIF(events.events, 0),
        2
    ) AS disruption_rate_pct,
    COALESCE(events.total_delay_minutes, 0) AS total_delay_minutes
FROM dw.dim_flight AS flight
JOIN dw.dim_airline AS airline
  ON airline.airline_sk = flight.airline_sk
LEFT JOIN sales_per_flight AS sales
  ON sales.flight_sk = flight.flight_sk
LEFT JOIN events_per_flight AS events
  ON events.flight_sk = flight.flight_sk
WHERE sales.flight_sk IS NOT NULL OR events.flight_sk IS NOT NULL;

CREATE OR REPLACE VIEW mart.q2_loyalty_by_status AS
SELECT
    link.link_type,
    tiers.loyalty,
    status.status_name,
    COUNT(base.sales_sk) AS sales,
    COALESCE(SUM(base.ticket_price), 0) AS ticket_revenue,
    ROUND(
        100.0 * COALESCE(SUM(base.ticket_price), 0)
        / NULLIF(
            SUM(SUM(base.ticket_price)) OVER (
                PARTITION BY link.link_type, tiers.loyalty
            ),
            0
        ),
        2
    ) AS pct_of_tier_ticket_revenue,
    link.link_order,
    tiers.tier_order,
    status.sort_order
FROM (VALUES
    (1, 'Official (same-day)'::TEXT),
    (2, 'Estimate (next flight)'::TEXT)
) AS link (link_order, link_type)
CROSS JOIN (
    SELECT
        loyalty,
        CASE loyalty
            WHEN 'Platinum' THEN 1
            WHEN 'Gold' THEN 2
            WHEN 'Silver' THEN 3
            WHEN 'Bronze' THEN 4
            ELSE 5
        END AS tier_order
    FROM dw.dim_passenger
    WHERE passenger_sk <> 0
    GROUP BY loyalty
) AS tiers
CROSS JOIN dw.dim_flight_status AS status
LEFT JOIN mart.base_sale_status AS base
  ON base.link_order = link.link_order
 AND base.loyalty = tiers.loyalty
 AND base.status_sk = status.status_sk
 AND base.passenger_sk <> 0
GROUP BY
    link.link_type, link.link_order, tiers.loyalty, tiers.tier_order,
    status.status_name, status.sort_order
ORDER BY link.link_order, tiers.tier_order, status.sort_order;

CREATE OR REPLACE VIEW mart.q2_loyalty_coverage AS
SELECT
    groups.passenger_group,
    COUNT(sales.sales_sk) AS sales,
    COALESCE(SUM(sales.ticket_price), 0) AS ticket_revenue,
    ROUND(
        100.0 * COUNT(sales.sales_sk)
        / NULLIF(SUM(COUNT(sales.sales_sk)) OVER (), 0),
        2
    ) AS pct_of_sales
FROM (VALUES
    (1, 'Known passenger with loyalty tier'::TEXT, FALSE),
    (2, 'Unknown passenger (not in passenger list)'::TEXT, TRUE)
) AS groups (group_order, passenger_group, is_unknown)
LEFT JOIN dw.fact_sales AS sales
  ON (sales.passenger_sk = 0) = groups.is_unknown
GROUP BY groups.group_order, groups.passenger_group
ORDER BY groups.group_order;

CREATE OR REPLACE VIEW mart.q3_return_after_status AS
WITH experience AS (
    SELECT
        base.link_order,
        base.status_sk,
        base.source_passenger_id,
        EXISTS (
            SELECT 1
            FROM dw.fact_sales AS later_sale
            JOIN dw.dimdate AS later_date
              ON later_date.datekey = later_sale.sale_datekey
            WHERE later_sale.source_passenger_id = base.source_passenger_id
              AND later_date.fulldate > base.flight_date
        ) AS bought_again
    FROM mart.base_sale_status AS base
    WHERE base.status_sk <> 0
)
SELECT
    link.link_type,
    status.status_name AS status_experienced,
    COUNT(DISTINCT experience.source_passenger_id) AS passengers,
    COUNT(DISTINCT experience.source_passenger_id)
        FILTER (WHERE experience.bought_again) AS passengers_who_bought_again,
    ROUND(
        100.0 * COUNT(DISTINCT experience.source_passenger_id)
            FILTER (WHERE experience.bought_again)
        / NULLIF(COUNT(DISTINCT experience.source_passenger_id), 0),
        2
    ) AS return_rate_pct,
    link.link_order,
    status.sort_order
FROM (VALUES
    (1, 'Official (same-day)'::TEXT),
    (2, 'Estimate (next flight)'::TEXT)
) AS link (link_order, link_type)
CROSS JOIN dw.dim_flight_status AS status
LEFT JOIN experience
  ON experience.link_order = link.link_order
 AND experience.status_sk = status.status_sk
WHERE status.status_sk <> 0
GROUP BY link.link_type, link.link_order, status.status_name, status.sort_order
ORDER BY link.link_order, status.sort_order;

CREATE OR REPLACE VIEW mart.q3_purchases_per_passenger AS
SELECT purchases.purchases AS purchases_per_passenger, COUNT(*) AS passengers
FROM (
    SELECT source_passenger_id, COUNT(*) AS purchases
    FROM dw.fact_sales
    GROUP BY source_passenger_id
) AS purchases
GROUP BY purchases.purchases
ORDER BY purchases.purchases;

CREATE OR REPLACE VIEW mart.api_dashboard_sales_summary AS
SELECT
    COUNT(*) AS transactions,
    COALESCE(SUM(ticket_price), 0) AS ticket_revenue,
    COALESCE(SUM(total_amount), 0) AS total_amount
FROM dw.fact_sales;

CREATE OR REPLACE VIEW mart.api_dashboard_flight_status_summary AS
SELECT
    COUNT(*) AS events,
    COUNT(*) FILTER (WHERE is_delayed) AS delayed,
    COUNT(*) FILTER (WHERE is_cancelled) AS cancelled,
    COALESCE(SUM(delay_minutes) FILTER (WHERE is_delayed), 0) AS delay_minutes
FROM dw.fact_flight_status;

CREATE OR REPLACE VIEW mart.api_dashboard_quality_summary AS
SELECT
    (SELECT COUNT(*) FROM stg.rejects) AS rejected_rows,
    (SELECT COUNT(*) FROM stg.quality_log) AS logged_changes;

CREATE OR REPLACE VIEW mart.api_dashboard_revenue_by_status AS
SELECT status_name, sales, ticket_revenue, pct_of_ticket_revenue
FROM mart.q1_revenue_by_status
WHERE link_order = 1
ORDER BY sort_order;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'kmdw_dashboard_reader') THEN
        EXECUTE 'GRANT USAGE ON SCHEMA mart TO kmdw_dashboard_reader';
        EXECUTE 'GRANT SELECT ON mart.api_dashboard_sales_summary TO kmdw_dashboard_reader';
        EXECUTE 'GRANT SELECT ON mart.api_dashboard_flight_status_summary TO kmdw_dashboard_reader';
        EXECUTE 'GRANT SELECT ON mart.api_dashboard_quality_summary TO kmdw_dashboard_reader';
        EXECUTE 'GRANT SELECT ON mart.api_dashboard_revenue_by_status TO kmdw_dashboard_reader';
    END IF;
END
$$;
