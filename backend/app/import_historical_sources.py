import argparse
import asyncio
import csv
import json
from pathlib import Path
from urllib.parse import urlsplit

import asyncpg

from .kafka_ingest import parse_payload

WORKSPACE_ROOT = Path(__file__).resolve().parents[2]
PASSENGER_HEADERS = ["lineno", "line"]
KAFKA_HEADERS = ["msg"]
KAFKA_EXPECTED_FIELDS = {
    "event_id",
    "flight_id",
    "flight_date",
    "status",
    "delay_minutes",
    "update_time",
}
KAFKA_REQUIRED_FIELDS = {"event_id", "flight_date", "status", "update_time"}


def load_env(path):
    values = {}
    for raw in path.read_text(encoding="utf-8-sig").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def read_passengers(path):
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        if reader.fieldnames != PASSENGER_HEADERS:
            raise ValueError("Passenger CSV must have exactly the headers lineno,line.")
        rows = list(reader)

    records = []
    line_numbers = []
    for row in rows:
        if None in row or row.get("line") is None:
            raise ValueError("Passenger CSV contains a malformed row.")
        try:
            line_number = int(row["lineno"])
            fields = next(csv.reader([row["line"]]))
        except (TypeError, ValueError, csv.Error, StopIteration) as exc:
            raise ValueError("Passenger CSV contains an invalid line or line number.") from exc
        if len(fields) not in {1, 4}:
            raise ValueError("Passenger source lines must contain one or four CSV fields.")

        values = [value if value != "" else None for value in fields]
        values.extend([None] * (4 - len(values)))
        line_numbers.append(line_number)
        records.append(
            (
                line_number,
                row["line"],
                values[0],
                values[1],
                values[2],
                values[3],
                sum(value is not None for value in values),
            )
        )

    if not records or line_numbers != list(range(min(line_numbers), max(line_numbers) + 1)):
        raise ValueError("Passenger line numbers must be unique and continuous in file order.")
    return records


def read_kafka_messages(path):
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        if reader.fieldnames != KAFKA_HEADERS:
            raise ValueError("Kafka CSV must have exactly the header msg.")
        rows = list(reader)

    records = []
    for row_number, row in enumerate(rows, start=1):
        if None in row or row.get("msg") is None:
            raise ValueError("Kafka CSV contains a malformed row.")
        message = row["msg"]
        try:
            document = json.loads(message)
        except json.JSONDecodeError as exc:
            raise ValueError("Kafka CSV contains invalid JSON.") from exc
        if not isinstance(document, dict) or not KAFKA_EXPECTED_FIELDS.issubset(document):
            raise ValueError("Each Kafka JSON message must contain the required event fields.")

        parsed = parse_payload(message.encode("utf-8"))
        if any(parsed[field] is None for field in KAFKA_REQUIRED_FIELDS):
            raise ValueError("Kafka JSON contains an invalid required event field.")
        records.append(
            (
                row_number,
                message,
                parsed["event_id"],
                parsed["flight_id"],
                parsed["flight_date"],
                parsed["status"],
                parsed["delay_minutes"],
                parsed["update_time"],
            )
        )
    if not records:
        raise ValueError("Kafka CSV contains no messages.")
    return records


def validate_target(current):
    current_db = urlsplit(current.get("SUPABASE_DB_URL", ""))
    api_host = urlsplit(current.get("SUPABASE_URL", "")).hostname or ""
    project_ref = api_host.split(".")[0]
    matches_current = bool(
        project_ref
        and (
            project_ref in (current_db.hostname or "")
            or project_ref in (current_db.username or "")
        )
    )
    if not current.get("SUPABASE_DB_URL") or not matches_current:
        raise RuntimeError("Database target check failed; no historical rows were imported.")


async def import_sources(passenger_records, kafka_records, database_url):
    connection = await asyncpg.connect(database_url)
    try:
        async with connection.transaction():
            target_counts = await connection.fetchrow(
                """SELECT
                       (SELECT COUNT(*) FROM bronze.passenger_raw_lines) AS passengers,
                       (SELECT COUNT(*) FROM bronze.kafka_raw_history) AS kafka"""
            )
            source_counts = await connection.fetchrow(
                """SELECT
                       (SELECT COUNT(*) FROM public.passengers_raw) AS passengers,
                       (SELECT COUNT(*) FROM public.kafka_messages_airport_raw) AS kafka"""
            )
            if target_counts["passengers"] or target_counts["kafka"]:
                raise RuntimeError(
                    "Historical Bronze tables are not empty; refusing to overwrite or merge."
                )
            if (
                source_counts["passengers"] != len(passenger_records)
                or source_counts["kafka"] != len(kafka_records)
            ):
                raise RuntimeError(
                    "Export row counts no longer match the current project's source tables."
                )

            await connection.copy_records_to_table(
                "passenger_raw_lines",
                schema_name="bronze",
                records=passenger_records,
                columns=(
                    "lineno",
                    "line",
                    "parsed_key",
                    "parsed_name",
                    "parsed_email",
                    "parsed_loyalty",
                    "parsed_field_count",
                ),
            )
            await connection.copy_records_to_table(
                "kafka_raw_history",
                schema_name="bronze",
                records=kafka_records,
                columns=(
                    "import_row_number",
                    "msg",
                    "event_id",
                    "flight_id",
                    "flight_date",
                    "status",
                    "delay_minutes",
                    "update_time",
                ),
            )
    finally:
        await connection.close()


def main():
    parser = argparse.ArgumentParser(
        description="Import verified historical raw passenger and Kafka CSV exports into Bronze."
    )
    parser.add_argument("passengers_csv", type=Path)
    parser.add_argument("kafka_csv", type=Path)
    args = parser.parse_args()

    passenger_records = read_passengers(args.passengers_csv)
    kafka_records = read_kafka_messages(args.kafka_csv)
    current = load_env(WORKSPACE_ROOT / ".env")
    validate_target(current)

    asyncio.run(
        import_sources(
            passenger_records,
            kafka_records,
            current["SUPABASE_DB_URL"],
        )
    )
    print(
        "Imported {} passenger raw lines and {} historical Kafka JSON messages into Bronze."
        .format(len(passenger_records), len(kafka_records))
    )


if __name__ == "__main__":
    main()
