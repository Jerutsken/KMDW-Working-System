-- Manual, one-time setup for the backend dashboard reporting role.
-- Run as the database owner in Supabase SQL Editor. Do not add a password here.
-- The views expose aggregates only; the application role receives no direct
-- access to dw facts or the RLS-protected stg audit rows.

CREATE ROLE kmdw_dashboard_reader
    NOLOGIN
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE
    NOINHERIT
    NOBYPASSRLS;

ALTER ROLE kmdw_dashboard_reader
    SET default_transaction_read_only = on;
GRANT CONNECT ON DATABASE postgres TO kmdw_dashboard_reader;

CREATE OR REPLACE VIEW mart.api_dashboard_sales_summary AS
SELECT COUNT(*) AS transactions,
       COALESCE(SUM(ticket_price), 0) AS ticket_revenue,
       COALESCE(SUM(total_amount), 0) AS total_amount
FROM dw.fact_sales;

CREATE OR REPLACE VIEW mart.api_dashboard_flight_status_summary AS
SELECT COUNT(*) AS events,
       COUNT(*) FILTER (WHERE is_delayed) AS delayed,
       COUNT(*) FILTER (WHERE is_cancelled) AS cancelled,
       COALESCE(SUM(delay_minutes) FILTER (WHERE is_delayed), 0) AS delay_minutes
FROM dw.fact_flight_status;

CREATE OR REPLACE VIEW mart.api_dashboard_quality_summary AS
SELECT (SELECT COUNT(*) FROM stg.rejects) AS rejected_rows,
       (SELECT COUNT(*) FROM stg.quality_log) AS logged_changes;

CREATE OR REPLACE VIEW mart.api_dashboard_revenue_by_status AS
SELECT status_name, sales, ticket_revenue, pct_of_ticket_revenue
FROM mart.q1_revenue_by_status
WHERE link_order = 1
ORDER BY sort_order;

GRANT USAGE ON SCHEMA mart TO kmdw_dashboard_reader;
GRANT SELECT ON
    mart.api_dashboard_sales_summary,
    mart.api_dashboard_flight_status_summary,
    mart.api_dashboard_quality_summary,
    mart.api_dashboard_revenue_by_status
TO kmdw_dashboard_reader;

-- After reviewing this script, set a unique password separately and do not
-- commit or share it:
-- ALTER ROLE kmdw_dashboard_reader
--     WITH LOGIN PASSWORD '<set-a-unique-secret-here>';

-- Read-only permission checks:
SELECT has_database_privilege(
           'kmdw_dashboard_reader',
           'postgres',
           'CONNECT'
       ) AS database_connect,
       has_schema_privilege('kmdw_dashboard_reader', 'mart', 'USAGE') AS mart_usage,
       has_schema_privilege('kmdw_dashboard_reader', 'dw', 'USAGE') AS dw_usage,
       has_schema_privilege('kmdw_dashboard_reader', 'stg', 'USAGE') AS stg_usage,
       has_table_privilege(
           'kmdw_dashboard_reader',
           'mart.api_dashboard_quality_summary',
           'SELECT'
       ) AS quality_summary_select,
       has_table_privilege(
           'kmdw_dashboard_reader',
           'mart.api_dashboard_revenue_by_status',
           'SELECT'
       ) AS revenue_view_select;
