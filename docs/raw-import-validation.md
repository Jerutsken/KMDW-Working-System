# New Supabase Raw Import Inventory

**Checked:** 2026-12-11  
**Method:** PostgreSQL catalog inspection and exact `COUNT(*)` queries using the configured database connection in read-only transactions. No row contents or credentials were read or recorded.

The connection succeeded as `postgres` to database `postgres`, with `transaction_read_only=on`. All eight user tables are in the `public` schema; no `stg`, `dw`, or `mart` schemas were present.

| Table | Rows | Columns |
|---|---:|---|
| `public.airlines_raw` | 39 | `AirlineKey`, `AirlineName`, `Alliance` |
| `public.airports_raw` | 216 | `AirportKey`, `AirportName`, `City`, `Country` |
| `public.flights_raw` | 390 | `FlightKey`, `OriginAirportKey`, `DestinationAirportKey`, `AircraftType` |
| `public.passengers_raw` | 2,831 | `PassengerKey`, `FullName`, `Email`, `LoyaltyStatus` |
| `public.kafka_messages_airport_raw` | 970 | `event_id`, `flight_id`, `flight_date`, `status`, `delay_minutes`, `update_time` |
| `public.travel_agency_sales_001.csv` | 301 | `TransactionID`, `TransactionDate`, `PassengerID`, `FlightID`, `TicketPrice`, `Taxes`, `BaggageFees`, `TotalAmount` |
| `public.factairlinesales_source1_corporate_raw` | 100 | `transactionid`, `datekey`, `passengerkey`, `flightkey`, `ticketprice`, `taxes`, `baggagefees`, `totalamount` |
| `public.dimdate` | 731 | `datekey`, `fulldate`, `dayofmonth`, `dayname`, `dayofweek`, `month`, `monthname`, `quarter`, `year` |

The raw source tables are largely text-based; the Kafka delay and update-time fields are typed as `bigint` and `timestamp with time zone`. The corporate sales table already has typed integer, numeric, and date-key fields. Aggregate-only passenger checks found 8 rows with only `PassengerKey` populated and one repeated header row. The imported `public.dimdate` contains dates only through 2024-12-31; the cleaning document requires a generated 2023-2026 Gold date dimension, so this import is not sufficient for that purpose.

The documented input-to-cleaning-rule mapping is in [`raw-import-mapping.md`](./raw-import-mapping.md).

## Follow-up

This confirms tables and schemas, not data quality or correctness. Before transformations are written, map these actual names and columns to the documented rules and confirm whether the corporate sales table and date dimension are intended inputs or should be rebuilt. No row values were inspected.
