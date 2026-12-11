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

The supplied ZIP contains the React frontend, a codebase digest, and a PDF with the group's Silver cleaning SQL and Gold design/code excerpts. The ordered modules in this directory are the adapted implementation for the new project's `public` source tables. They preserve imported tables and write only to `stg`, `dw`, and `mart`. The passenger and Kafka transformations accept the user's decision to treat the existing structured imports as canonical inputs; they cannot restore the original line/JSON serialization that the PDF's Bronze design describes.

Run order is enforced by `backend/app/pipeline.py`: `00_audit`, airlines, flights, airports, passengers, agency, corporate, Kafka, then Gold steps 4–7. Flights must precede airports. Gold step 4 onward rebuilds the Gold layer from Silver; after changing Silver, rerun Gold steps 4–7. Each module runs in its own transaction. Review the modules and validate on a non-production project before using the pipeline endpoint.
