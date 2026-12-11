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

The supplied ZIP contains the React frontend, a codebase digest, and a PDF with the group's Silver cleaning SQL and Gold design/code excerpts. The ordered modules preserve the imported public tables and write to `stg`, `dw`, and `mart`. Passenger cleaning now reads the restored original lines in `bronze.passenger_raw_lines`; Kafka cleaning reads the historical JSON in `bronze.kafka_raw_history` plus future live events in `bronze.kafka_messages`.

The migrations in `migrations/` create the live Kafka table and the restored historical Bronze tables/view. They do not move or alter existing public tables. `app.import_historical_sources` loads the supplied historical CSV exports into empty Bronze archive tables and preserves the original `line` and `msg` strings.

Run order is enforced by `backend/app/pipeline.py`: `00_audit`, airlines, flights, airports, passengers, agency, corporate, Kafka, then Gold steps 4–7. Flights must precede airports. The Kafka step reads the historical Bronze archive and live Bronze stream, not the structured public comparison copy. Gold step 4 onward rebuilds the Gold layer from Silver; after changing Silver, rerun Gold steps 4–7. Each module runs in its own transaction. Review the modules and validate on a non-production project before using the pipeline endpoint.
