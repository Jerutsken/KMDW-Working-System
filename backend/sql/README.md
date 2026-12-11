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

The dashboard's **Run pipeline** action first validates and appends staged CSV rows, removes exact duplicate raw rows, then checks required sources and runs the SQL modules. Supported headers map to `public.airlines_raw`, `public.flights_raw`, `public.airports_raw`, `public."travel_agency_sales_001.csv"`, `public.factairlinesales_source1_corporate_raw`, `bronze.passenger_raw_lines`, and `bronze.kafka_raw_history`. Multiple staged files targeting the same source are appended in upload order. Passenger and historical Kafka row numbers are shifted so their Bronze primary keys remain unique; corporate transactions already present with identical values are skipped, while conflicting values for the same transaction ID stop the import for review. Silver modules also apply their existing business-key cleanup, such as selecting one airline/flight/airport key or the latest Kafka event. Unknown formats and JSON/TXT uploads stay staged with an unsupported-format detail. Live Kafka ingestion is not imported by this action. Required source tables must be non-empty before transformations can run.

`gold_07.sql` reapplies the dashboard reader's grants to the four `mart.api_dashboard_*` views after they are recreated, when the `kmdw_dashboard_reader` role exists. Configure production authentication and protect the operator-only upload and pipeline routes before exposing the dashboard.
