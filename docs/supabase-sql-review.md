# Live Silver/Gold SQL Review

**Reviewed:** 2026-12-11  
**Method:** Read-only PostgreSQL catalog queries using the local `SUPABASE_DB_URL` connection. No rows, schema objects, grants, or policies were changed during this export/review.

## Export

[`supabase-live-view-definitions.sql`](./supabase-live-view-definitions.sql) contains the 15 live view definitions reconstructed by PostgreSQL `pg_get_viewdef`: two views in `stg` and 13 in `mart` (the nine original analytics views plus four dashboard API views). The export is ordered by view dependencies.

This is the actual SQL logic currently stored for those views, not the original authoring or migration text. The database has 20 physical `stg` tables and 10 physical `dw` tables, but PostgreSQL does not retain the `CREATE TABLE`, `INSERT`, `UPDATE`, or ETL statements that originally populated them. No user routines or triggers were found in `stg`, `dw`, or `mart`. Consequently, this export cannot recover the transformations that built tables such as `stg.airline_clean`, `stg.agency_t1/t2`, or the Gold dimensions and facts. It is not a complete schema dump or a deployable migration.

## Findings to resolve before treating the views as approved transformation rules

1. **Hard-coded record corrections:** `stg.v_agency_parsed` rewrites specific transaction IDs and passenger IDs, including `P90001`/`P90002` mappings. `stg.v_passenger_parsed` also contains literal passenger-key repairs. Confirm these mappings against an approved crosswalk; do not generalize them into a `+1000` rule without owner confirmation.
2. **Passenger CSV parsing:** `stg.v_passenger_parsed` splits each source line with `split_part(..., ',')`. This does not honor quoted commas in CSV fields, so names or other fields containing commas can shift columns and be rejected or misparsed.
3. **Date and amount assumptions:** The agency view accepts three date text patterns, interprets slash dates as `MM/DD/YYYY`, and strips `$` and commas from amounts. It does not carry currency metadata. Confirm date conventions, currency, and whether malformed calendar dates and inconsistent totals should be rejected.
4. **Official versus estimated status:** `mart.base_sale_status` creates two interpretations per sale: official same-day and estimated next-flight. `mart.q1_revenue_by_status` reports both, while the dashboard API deliberately filters to official (`link_order = 1`). Keep that distinction visible; previously documented live data had no same-day agency matches.
5. **Disruption rate definition:** `mart.q1_flight_revenue_vs_disruption` adds delayed-event and cancelled-event counts for its disruption numerator. Confirm that these flags are mutually exclusive or that double-counting an event with both flags is intended.
6. **Return-after-status definition:** `mart.q3_return_after_status` counts a passenger as returning when any later sale has a sale date after the experienced flight date, matched using `source_passenger_id`. Confirm that this cross-channel, date-based rule is the intended definition.

## Status

The database-resident view logic has been exported. The ZIP also contains a cleaning PDF with the group's Silver SQL and Gold design/code excerpts; those rules are mapped to the new project's imported table schemas in [`raw-import-mapping.md`](./raw-import-mapping.md). The PDF is useful as the transformation specification, but it is not a set of standalone, directly executable module files. Its SQL must be transcribed into version-controlled modules and adapted to the new import relation names, column casing, and already-structured passenger/Kafka data before execution. Do not execute extracted PDF text as a single script.
