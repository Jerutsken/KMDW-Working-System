# Live Supabase Validation

**Checked:** 2026-12-11  
**Scope:** Baseline schema inventory, exact row counts, reporting-role setup verification, database-role grants, RLS status, and documented data-rule questions.

## Method and safety

The initial inventory used the local `SUPABASE_DB_URL` as `postgres`, with read-only checks. The reporting setup was subsequently applied on 2026-12-11 as a separate, authorized DDL/grants operation. It did not insert, update, or delete warehouse rows or add RLS policies.

This is a point-in-time inventory. A later catalog export and SQL review is documented in [`supabase-sql-review.md`](./supabase-sql-review.md). That follow-up found an additional `stg.kafka_raw_backup` table omitted from this original inventory; its row count and contents were not inspected.

## Reporting access setup (applied)

The manual setup script at [`supabase-reporting-setup.sql`](./supabase-reporting-setup.sql) was applied to the connected project as `postgres`. It created four aggregate views in `mart` and the `kmdw_dashboard_reader` role. A unique password was generated locally and saved only in the ignored local `.env` as `SUPABASE_READONLY_DB_URL`; it is not included in this report.

Read-only verification confirmed that the role can connect to `postgres`, use `mart`, and select all four API views. All four aggregate queries and the dashboard's staging-catalog query succeeded. The role has no `USAGE` on `stg` or `dw`, and direct `SELECT` on `dw.fact_sales` and `stg.rejects` was denied. Its transaction read-only setting was `on`. No warehouse row data or raw audit rows were changed or exposed during verification.

## Initial schema inventory (before reporting setup)

The schemas and objects expected by the warehouse documentation are present:

| Schema | Objects |
|---|---|
| `stg` | 20 tables and 2 views |
| `dw` | 10 tables |
| `mart` | 9 existing views |

### Staging tables and exact row counts

| Table | Rows |
|---|---:|
| `stg.airlines_raw` | 39 |
| `stg.airline_clean` | 39 |
| `stg.flights_raw` | 390 |
| `stg.flight_clean` | 390 |
| `stg.airports_raw` | 216 |
| `stg.airport_clean` | 221 |
| `stg.passengers_raw` | 2,831 |
| `stg.passenger_clean` | 1,627 |
| `stg.passenger_crosswalk` | 1,195 |
| `stg.agency_raw` | 301 |
| `stg.agency_t1` | 301 |
| `stg.agency_t2` | 300 |
| `stg.corporate_raw` | 100 |
| `stg.corporate_t1` | 100 |
| `stg.corporate_t2` | 100 |
| `stg.kafka_raw` | 970 |
| `stg.kafka_raw_backup` | Not checked |
| `stg.kafka_status_clean` | 970 |
| `stg.rejects` | 10 |
| `stg.quality_log` | 1,752 |

The two staging views are `stg.v_agency_parsed` and `stg.v_passenger_parsed`.

### Gold tables and exact row counts

| Table | Rows |
|---|---:|
| `dw.dimdate` | 1,461 |
| `dw.time_nodes` | 1,531 |
| `dw.dim_airline` | 40 |
| `dw.dim_airport` | 222 |
| `dw.dim_flight` | 391 |
| `dw.dim_flight_status` | 4 |
| `dw.dim_passenger` | 1,628 |
| `dw.dim_sales_channel` | 3 |
| `dw.fact_sales` | 400 |
| `dw.fact_flight_status` | 970 |

The nine original mart views were:

- `mart.base_sale_status`
- `mart.q1_revenue_by_status`
- `mart.q1_revenue_by_status_channel`
- `mart.q1_flight_status_events`
- `mart.q1_flight_revenue_vs_disruption`
- `mart.q2_loyalty_by_status`
- `mart.q2_loyalty_coverage`
- `mart.q3_return_after_status`
- `mart.q3_purchases_per_passenger`

The reporting setup added `mart.api_dashboard_sales_summary`, `mart.api_dashboard_flight_status_summary`, `mart.api_dashboard_quality_summary`, and `mart.api_dashboard_revenue_by_status`, bringing the current `mart` view count to 13. The documented table inventories and counts match, except that the live catalog also contains `stg.kafka_raw_backup`, which is not listed in the supplied documentation.

## Permissions and row-level security

The validation connection was `postgres`, which had `USAGE` and `CREATE` privileges on `stg`, `dw`, and `mart`. Do not use this privileged connection for the dashboard's reporting endpoint.

The following application roles were checked:

| Role | `USAGE` on `stg`/`dw`/`mart` | `SELECT` on reporting facts, audit tables, and checked mart view |
|---|---|---|
| `anon` | No | No |
| `authenticated` | No | No |
| `service_role` | No | No |

`service_role` has the PostgreSQL `BYPASSRLS` attribute, but still has no schema usage or `SELECT` privileges on the checked reporting objects. The separate `kmdw_dashboard_reader` role now has `USAGE` only on `mart` and `SELECT` only on the four API aggregate views; direct access to `stg` and `dw` remains denied. The earlier proposed `kmdw_readonly` role does not exist.

RLS status on reporting objects:

| Object(s) | RLS | Policies |
|---|---|---:|
| `stg.rejects`, `stg.quality_log` | Enabled, not forced | 0 |
| `dw.fact_sales`, `dw.fact_flight_status` | Disabled | 0 |
| Nine `mart` views | Not table relations; RLS does not apply directly | 0 |

**Important:** granting `SELECT` on `stg.rejects` and `stg.quality_log` to an ordinary role is not enough to make their rows visible while RLS is enabled and there are no policies. The applied owner-controlled quality aggregate view returns only the two counts; the reporting role has `SELECT` on that view and no direct audit-table access. The setup added no RLS policies or grants on the raw audit tables.

The PostgREST exposed-schema configuration was not inspected. The current application design reads through the backend, so direct browser access to `dw`/`mart` is not required.

## Data checks and unresolved business rules

### Passenger-key mapping — open

- The 400 sales rows all resolve to the Gold `UNKNOWN` passenger member; zero have a known passenger.
- The documentation notes a possible `+1000` mapping between sales IDs (`P00001`–`P00400`) and passenger IDs, but says it has not been confirmed.
- **Decision needed:** confirm or reject that mapping with the data owner. Until then, do not apply it; loyalty and return analyses remain limited.

### Flight-status matching — open for source validation

| Sales channel | Sales | Same-day status matches | Next-flight estimate matches | Known passenger |
|---|---:|---:|---:|---:|
| Agency | 300 | 0 | 299 | 0 |
| Corporate | 100 | 100 | 100 | 0 |

The documented definition treats same-day matches as **Official** and next-flight matches as **Estimate**. The official revenue view currently returns 67 On Time sales (42,670), 27 Delayed (16,880), 6 Cancelled (2,970), and 300 with no matched status (198,750).

- **Decision needed:** confirm why agency records have no same-day event and whether the next-flight estimate is acceptable for comparison. Keep estimates clearly labelled; do not present them as official matches.

### Currency display — confirm before production

The database stores numeric amounts without currency metadata, while the supplied document uses both `$` and `₱` in its examples and summaries. The current dashboard formatter displays Philippine pesos based on the documented KPI notation.

- **Decision needed:** confirm the warehouse currency and dashboard symbol with the data owner before production reporting.

### Other documented modeling choices

- Agency and corporate Silver columns use different naming conventions; the existing Gold facts reconcile them. Avoid renaming Silver columns without an agreed data-contract change.
- Kafka audit entries use `kafka_raw` as their `source_name`, while the other cleaning scripts use schema-qualified source names. This is a lineage consistency issue, not a row-count failure.

## Recommended next actions

1. Keep the marts private from browser roles; review and manually apply the aggregate-view reporting setup if approved.
2. Set the reporting-role password locally and validate access through the backend, without granting direct access to audit rows or fact tables.
3. Confirm passenger mapping, agency status matching/estimate semantics, and currency with the data owner.
4. Export and review the live SQL definitions separately before changing or rerunning the transformations.
