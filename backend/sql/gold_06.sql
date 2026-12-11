UPDATE dw.fact_sales AS sales
SET
    official_status_sk = COALESCE(matches.same_day_status_sk, 0),
    official_match_method = CASE
        WHEN matches.same_day_event_id IS NOT NULL THEN 'SAME_DAY'
        ELSE 'NONE'
    END,
    official_flight_datekey = matches.same_day_datekey,
    official_event_id = matches.same_day_event_id,
    official_delay_minutes = matches.same_day_delay,
    est_status_sk = COALESCE(matches.same_day_status_sk, matches.next_flight_status_sk, 0),
    est_match_method = CASE
        WHEN matches.same_day_event_id IS NOT NULL THEN 'SAME_DAY'
        WHEN matches.next_flight_event_id IS NOT NULL THEN 'NEXT_FLIGHT'
        ELSE 'NONE'
    END,
    est_flight_datekey = COALESCE(matches.same_day_datekey, matches.next_flight_datekey),
    est_event_id = COALESCE(matches.same_day_event_id, matches.next_flight_event_id),
    est_delay_minutes = COALESCE(matches.same_day_delay, matches.next_flight_delay),
    est_days_sale_to_fly = matches.days_to_fly
FROM (
    SELECT
        source.sales_sk,
        same_day.status_sk AS same_day_status_sk,
        same_day.event_id AS same_day_event_id,
        same_day.flight_datekey AS same_day_datekey,
        same_day.delay_minutes AS same_day_delay,
        next_flight.status_sk AS next_flight_status_sk,
        next_flight.event_id AS next_flight_event_id,
        next_flight.flight_datekey AS next_flight_datekey,
        next_flight.delay_minutes AS next_flight_delay,
        flight_date.fulldate - sale_date.fulldate AS days_to_fly
    FROM dw.fact_sales AS source
    JOIN dw.dimdate AS sale_date
      ON sale_date.datekey = source.sale_datekey
    LEFT JOIN LATERAL (
        SELECT event.status_sk, event.event_id, event.flight_datekey, event.delay_minutes
        FROM dw.fact_flight_status AS event
        WHERE event.flight_sk = source.flight_sk
          AND event.flight_datekey = source.sale_datekey
          AND source.flight_sk <> 0
        ORDER BY event.update_time DESC, event.event_id DESC
        LIMIT 1
    ) AS same_day ON TRUE
    LEFT JOIN LATERAL (
        SELECT event.status_sk, event.event_id, event.flight_datekey, event.delay_minutes
        FROM dw.fact_flight_status AS event
        WHERE event.flight_sk = source.flight_sk
          AND event.flight_datekey >= source.sale_datekey
          AND source.flight_sk <> 0
        ORDER BY event.flight_datekey ASC, event.update_time DESC, event.event_id DESC
        LIMIT 1
    ) AS next_flight ON TRUE
    LEFT JOIN dw.dimdate AS flight_date
      ON flight_date.datekey = COALESCE(same_day.flight_datekey, next_flight.flight_datekey)
) AS matches
WHERE matches.sales_sk = sales.sales_sk;
