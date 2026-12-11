# Cleaning SQL modules

Place the group's original SQL scripts here, renamed to the ordered module filenames listed in `app/pipeline.py`:

- `00_audit.sql`
- `01_airlines.sql`
- `02_flights.sql`
- `03_airports.sql`
- `04_passengers.sql`
- `05_agency.sql`
- `06_corporate.sql`
- `07_kafka_optional.sql` (optional)
- `gold_04.sql` through `gold_07.sql`

The current ZIP supplied to this session contained only the React frontend. No cleaning PDF/SQL source was available, so these are deliberately not fabricated. The API refuses to report a successful run while required modules are missing or placeholders. Verify each script against the group's PDF and production database before enabling pipeline execution.
