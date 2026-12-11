# Raw Import to Cleaning Rules Mapping

**Reviewed:** 2026-12-11  
**Inputs:** New-project schema inventory, aggregate-only checks, and the cleaning PDF inside `KMDW Digest.zip`.

## Table mapping

| Documented input | Imported relation | Mapping and documented target |
|---|---|---|
| `airlines_raw` | `public.airlines_raw` (39 rows) | Same source, but imported columns are title-cased (`AirlineKey`, `AirlineName`). Normalize key with `TRIM`/`UPPER`; blank alliance becomes `None`; expect 39 clean airlines and 14 defaults. |
| `flights_raw` | `public.flights_raw` (390 rows) | Same source with title-cased columns. Derive airline key from the first two flight-key characters; repair `JK` to `JFK` on flight `AF023`; default blank airport/aircraft fields. Expect 390 clean flights and one logged correction. |
| `airports_raw` | `public.airports_raw` (216 rows) | Same source with title-cased columns. Standardize country spellings, keep the most complete duplicate airport row, and add the seven documented airports used by flights but absent from this file. Expected clean count is 221. |
| `passengers_raw` | `bronze.passenger_raw_lines` (2,831 rows); preserved structured copy: `public.passengers_raw` | The historical export restores `lineno` plus the exact original `line`. Parsed columns are stored alongside the line for the SQL cleaning step. Eight rows contain only one CSV field and one repeated header is retained for rejection/audit. The existing public table is unchanged. Apply documented key/email/tier fixes, merge duplicate people by email keeping the highest key, and build the crosswalk. Expected clean/crosswalk counts are 1,627/1,195. |
| `agency_raw` | `public."travel_agency_sales_001.csv"` (301 rows) | Same eight fields, title-cased; the period in the relation name requires quoting. Normalize dates and `$`/comma amounts; repair the three transaction IDs and documented passenger IDs; default blank flight to `UNKNOWN`; reject the second exact copy of transaction 40010. Expected `agency_t1`/`agency_t2` counts are 301/300. |
| `corporate_raw` | `public.factairlinesales_source1_corporate_raw` (100 rows) | The eight columns and integer/numeric types correspond to the documented typed corporate source. Normalize the identifiers, convert `datekey` to a real sale date, and correct the documented 10092 total from 1205 to 1305 while retaining the original in the quality log. Expected `corporate_t1`/`corporate_t2` counts are 100/100. Confirm data values before treating this unusually named relation as the canonical raw source. |
| `kafka_raw` | `bronze.kafka_raw_history` (970 rows); preserved structured copy: `public.kafka_messages_airport_raw`; live stream: `bronze.kafka_messages` | The historical export restores each exact JSON `msg` as text and stores parsed event columns alongside it. The imported messages have all six expected fields and match the current structured table after parsing. New live events keep raw bytes and Kafka topic/partition/offset in the separate live table. Cleaning combines historical and live Bronze sources, keeps the latest update per event, sets cancelled-event delay to zero, and retains rejects/quality logging. Expected historical clean count is 970, with 13 cancelled-delay corrections. |

Identifiers in the imported tables are mixed-case while most documented SQL uses unquoted lowercase names. Preserve the imported tables and adapt through explicit, quoted source references or controlled aliases; do not rename or drop imported tables as part of the cleaning run.

## Generated calendar (not a raw source)

The PDF defines `dw.dimdate` as a generated Gold dimension for 2023-01-01 through 2026-12-31 (1,461 dates), with a related `dw.time_nodes` hierarchy. The imported `public.dimdate` has 731 unique dates from 2023-01-01 through 2024-12-31. It is not a raw input and does not meet the documented Gold range; generate the documented calendar in the warehouse rather than using this shorter table as-is.

## Rules and assumptions

- **Passenger ID mapping:** The PDF explicitly leaves the proposed `+1000` sales-to-passenger mapping unconfirmed. Keep unmatched sales on `UNKNOWN`; do not apply `+1000` without owner approval.
- **Flight-status matching:** Keep official same-day matches distinct from next-flight estimates. The PDF reports no same-day agency matches and says all 100 corporate sales match; do not invent agency matches.
- **Currency:** Cleaning examples use `$`, but the source schema has no currency field. Preserve amounts as numeric and avoid assigning a display currency until confirmed.
- **Bronze fidelity — restored:** The original passenger-line and Kafka-JSON exports are now preserved in separate Bronze history tables. Their parsed values match the existing structured imports; the original `public` tables remain untouched as comparison copies. Future live Kafka messages are stored separately with their original payload bytes.
- **Audit convention:** The PDF uses both `kafka_raw` and schema-qualified source names in audit rows. Standardize this to one documented convention in the new pipeline.

## Applied pipeline and validation

The ordered SQL modules in [`../backend/sql/`](../backend/sql/README.md) were applied to the new Supabase project on 2026-12-11. They rebuild `stg`, `dw`, and `mart`; the eight imported `public` tables remain unchanged.

On 2026-12-11, two migrations created the `bronze` history and streaming tables. The supplied files were imported as 2,831 passenger raw lines and 970 Kafka JSON messages. A read-only comparison confirmed exact passenger parsed-row and Kafka event matches against the existing public copies; the original `line` and `msg` strings are also preserved exactly. The live `bronze.kafka_messages` table remains empty until a Kafka producer sends events. No public rows were moved or changed.

Validated counts match the PDF: airline_clean 39, flight_clean 390, airport_clean 221, passenger_clean 1,627, passenger_crosswalk 1,195, agency_t1/t2 301/300, corporate_t1/t2 100/100, Kafka clean 970; Gold dimdate/time_nodes 1,461/1,531, dimensions 40/222/391/1,628/4/3, and facts 400/970. There are 10 rejects and 1,752 quality-log entries. Gold totals match: ticket revenue 261,270; total including taxes/fees 298,377. Status counts are 643 On Time, 296 Delayed (12,105 delay minutes), and 31 Cancelled. Flight-to-airline/airport and fact-to-date integrity checks returned zero missing links.

The earlier pipeline run completed all 12 modules using the structured public sources. The passenger and Kafka modules have since been switched to the historical Bronze sources. Read-only validation confirmed that both updated source transforms match the previous parsed/cleaned outputs (2,831 passenger rows and 970 Kafka events). The full pipeline has not yet been rerun with the restored Bronze sources; Silver/Gold currently reflect the prior successful run until the next operator-triggered run.

The new project now has a `kmdw_dashboard_reader` login role. It has `CONNECT` on `postgres`, `USAGE` on `mart`, and `SELECT` only on the four dashboard API views; it has no `USAGE` on `stg` or `dw`, and direct reads from `stg.rejects` and `dw.fact_sales` were denied. Its default transaction mode is read-only. A generated password and the new project's connection URL are stored only in the ignored local `.env`. The backend warehouse summary was verified using that connection; it returned 7 source datasets and 4 revenue-status rows.

The passenger `+1000` mapping remains intentionally unapplied; all 400 sales use the Gold UNKNOWN passenger member. The exact raw passenger lines and Kafka JSON cannot be reconstructed from their structured imports.
