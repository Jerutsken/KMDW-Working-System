import asyncio
import csv
import logging
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Callable

from .config import settings
from .import_historical_sources import read_kafka_messages, read_passengers
from .storage import (
    claim_staged_uploads,
    update_claimed_uploads,
    update_upload_status,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Dataset:
    key: str
    headers: tuple[str, ...]
    schema: str
    table: str
    columns: tuple[str, ...]
    reader: Callable[[Path], list[tuple]]
    dedupe_columns: tuple[str, ...]
    sequence_column: str | None = None


@dataclass(frozen=True)
class PreparedUpload:
    upload_id: int
    filename: str
    dataset: Dataset
    records: list[tuple]


class StagedUploadError(ValueError):
    pass


def _read_text_rows(path, headers, airport_rows=False):
    records = []
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source)
        try:
            actual_headers = next(reader)
        except StopIteration as exc:
            raise StagedUploadError("CSV file is empty.") from exc
        if tuple(actual_headers) != tuple(headers):
            raise StagedUploadError("CSV headers do not match a supported warehouse source.")

        for row_number, row in enumerate(reader, start=2):
            if airport_rows and row == [
                "OSL",
                "Oslo Airport",
                " Gardermoen",
                "Oslo",
                "Norway",
            ]:
                row = [
                    "OSL",
                    "Oslo Airport, Gardermoen",
                    "Oslo",
                    "Norway",
                ]
            if len(row) != len(headers):
                raise StagedUploadError(
                    f"Malformed CSV record at row {row_number}: expected {len(headers)} fields."
                )
            records.append(tuple(row))

    if not records:
        raise StagedUploadError("CSV contains no data records; nothing to append.")
    return records


def _read_corporate_rows(path):
    rows = _read_text_rows(
        path,
        (
            "transactionid",
            "datekey",
            "passengerkey",
            "flightkey",
            "ticketprice",
            "taxes",
            "baggagefees",
            "totalamount",
        ),
    )
    records = []
    for row_number, row in enumerate(rows, start=2):
        try:
            transaction_id = int(row[0])
        except ValueError as exc:
            raise StagedUploadError(
                f"Invalid transactionid at row {row_number}."
            ) from exc
        try:
            date_key = int(row[1]) if row[1] else None
        except ValueError as exc:
            raise StagedUploadError(f"Invalid datekey at row {row_number}.") from exc
        amounts = tuple(
            _decimal_or_none(value, row_number, field)
            for value, field in zip(row[4:], ("ticketprice", "taxes", "baggagefees", "totalamount"))
        )
        records.append((transaction_id, date_key, row[2] or None, row[3] or None, *amounts))
    return records


def _decimal_or_none(value, row_number, field):
    if not value:
        return None
    try:
        amount = Decimal(value)
    except InvalidOperation as exc:
        raise StagedUploadError(
            f"Invalid numeric value in {field} at row {row_number}."
        ) from exc
    if not amount.is_finite():
        raise StagedUploadError(
            f"Invalid numeric value in {field} at row {row_number}."
        )
    return amount


def _read_passenger_rows(path):
    try:
        return read_passengers(path)
    except (OSError, UnicodeError, csv.Error, ValueError) as exc:
        raise StagedUploadError(f"Passenger CSV validation failed: {exc}") from exc


def _read_kafka_rows(path):
    try:
        return read_kafka_messages(path)
    except (OSError, UnicodeError, csv.Error, ValueError) as exc:
        raise StagedUploadError(f"Historical Kafka CSV validation failed: {exc}") from exc


DATASETS = (
    Dataset(
        "airlines",
        ("AirlineKey", "AirlineName", "Alliance"),
        "public",
        "airlines_raw",
        ("AirlineKey", "AirlineName", "Alliance"),
        lambda path: _read_text_rows(path, ("AirlineKey", "AirlineName", "Alliance")),
        ("AirlineKey", "AirlineName", "Alliance"),
    ),
    Dataset(
        "flights",
        ("FlightKey", "OriginAirportKey", "DestinationAirportKey", "AircraftType"),
        "public",
        "flights_raw",
        ("FlightKey", "OriginAirportKey", "DestinationAirportKey", "AircraftType"),
        lambda path: _read_text_rows(
            path,
            ("FlightKey", "OriginAirportKey", "DestinationAirportKey", "AircraftType"),
        ),
        ("FlightKey", "OriginAirportKey", "DestinationAirportKey", "AircraftType"),
    ),
    Dataset(
        "airports",
        ("AirportKey", "AirportName", "City", "Country"),
        "public",
        "airports_raw",
        ("AirportKey", "AirportName", "City", "Country"),
        lambda path: _read_text_rows(
            path,
            ("AirportKey", "AirportName", "City", "Country"),
            airport_rows=True,
        ),
        ("AirportKey", "AirportName", "City", "Country"),
    ),
    Dataset(
        "agency",
        (
            "TransactionID",
            "TransactionDate",
            "PassengerID",
            "FlightID",
            "TicketPrice",
            "Taxes",
            "BaggageFees",
            "TotalAmount",
        ),
        "public",
        "travel_agency_sales_001.csv",
        (
            "TransactionID",
            "TransactionDate",
            "PassengerID",
            "FlightID",
            "TicketPrice",
            "Taxes",
            "BaggageFees",
            "TotalAmount",
        ),
        lambda path: _read_text_rows(
            path,
            (
                "TransactionID",
                "TransactionDate",
                "PassengerID",
                "FlightID",
                "TicketPrice",
                "Taxes",
                "BaggageFees",
                "TotalAmount",
            ),
        ),
        (
            "TransactionID",
            "TransactionDate",
            "PassengerID",
            "FlightID",
            "TicketPrice",
            "Taxes",
            "BaggageFees",
            "TotalAmount",
        ),
    ),
    Dataset(
        "corporate",
        (
            "transactionid",
            "datekey",
            "passengerkey",
            "flightkey",
            "ticketprice",
            "taxes",
            "baggagefees",
            "totalamount",
        ),
        "public",
        "factairlinesales_source1_corporate_raw",
        (
            "transactionid",
            "datekey",
            "passengerkey",
            "flightkey",
            "ticketprice",
            "taxes",
            "baggagefees",
            "totalamount",
        ),
        _read_corporate_rows,
        (
            "transactionid",
            "datekey",
            "passengerkey",
            "flightkey",
            "ticketprice",
            "taxes",
            "baggagefees",
            "totalamount",
        ),
    ),
    Dataset(
        "passenger_history",
        ("lineno", "line"),
        "bronze",
        "passenger_raw_lines",
        (
            "lineno",
            "line",
            "parsed_key",
            "parsed_name",
            "parsed_email",
            "parsed_loyalty",
            "parsed_field_count",
        ),
        _read_passenger_rows,
        ("line",),
        "lineno",
    ),
    Dataset(
        "kafka_history",
        ("msg",),
        "bronze",
        "kafka_raw_history",
        (
            "import_row_number",
            "msg",
            "event_id",
            "flight_id",
            "flight_date",
            "status",
            "delay_minutes",
            "update_time",
        ),
        _read_kafka_rows,
        ("msg",),
        "import_row_number",
    ),
)
DATASETS_BY_HEADERS = {dataset.headers: dataset for dataset in DATASETS}


def _stored_file_path(upload):
    stored_name = upload["stored_name"]
    if not stored_name or Path(stored_name).name != stored_name:
        raise StagedUploadError("Staged file has an invalid storage name.")
    root = settings.upload_dir.resolve()
    path = (root / stored_name).resolve()
    if path.parent != root:
        raise StagedUploadError("Staged file is outside the configured upload directory.")
    if not path.is_file():
        raise StagedUploadError("Staged file is missing from the upload directory.")
    return path


def _detect_dataset(path):
    if path.suffix.lower() != ".csv":
        return None
    try:
        with path.open(encoding="utf-8-sig", newline="") as source:
            headers = tuple(next(csv.reader(source)))
    except (OSError, UnicodeError, csv.Error, StopIteration):
        return None
    return DATASETS_BY_HEADERS.get(headers)


async def ingest_staged_uploads(connection, run_id):
    claimed = claim_staged_uploads(run_id)
    summary = {"imported": [], "unsupported": []}
    if not claimed:
        return summary

    prepared = []
    unsupported = []
    database_committed = False
    try:
        for upload in claimed:
            try:
                path = _stored_file_path(upload)
            except StagedUploadError as exc:
                update_upload_status(upload["id"], "Failed", str(exc), run_id)
                raise

            dataset = _detect_dataset(path)
            if dataset is None:
                detail = (
                    "Unsupported file type or CSV headers; file remains staged for mapping."
                )
                update_upload_status(upload["id"], "Staged", detail, run_id)
                unsupported.append(upload["original_name"])
                continue
            try:
                records = dataset.reader(path)
            except StagedUploadError as exc:
                update_upload_status(upload["id"], "Failed", str(exc), run_id)
                raise
            except (OSError, UnicodeError, csv.Error) as exc:
                message = f"Could not read staged CSV ({type(exc).__name__})."
                update_upload_status(upload["id"], "Failed", message, run_id)
                raise StagedUploadError(message) from exc
            prepared.append(
                PreparedUpload(upload["id"], upload["original_name"], dataset, records)
            )

        imported_details = []
        if prepared:
            async with connection.transaction():
                for item in prepared:
                    dataset = item.dataset
                    records = item.records
                    if dataset.sequence_column:
                        current_max = await connection.fetchval(
                            f'SELECT COALESCE(MAX("{dataset.sequence_column}"), 0) '
                            f'FROM "{dataset.schema}"."{dataset.table}"'
                        )
                        records = [
                            (row[0] + current_max, *row[1:])
                            for row in records
                        ]

                    if dataset.key == "corporate":
                        appended = await _append_corporate_rows(connection, records)
                        duplicates_removed = len(records) - appended
                    else:
                        await connection.copy_records_to_table(
                            dataset.table,
                            schema_name=dataset.schema,
                            records=records,
                            columns=dataset.columns,
                        )
                        duplicates_removed = await _remove_exact_duplicates(
                            connection, dataset
                        )

                    imported_details.append(
                        {
                            "upload_id": item.upload_id,
                            "filename": item.filename,
                            "dataset": dataset.key,
                            "rows": len(item.records),
                            "duplicates_removed": duplicates_removed,
                            "schema": dataset.schema,
                            "table": dataset.table,
                        }
                    )
            database_committed = True

        for detail in imported_details:
            update_upload_status(
                detail["upload_id"],
                "Imported",
                f"Processed {detail['rows']} input row(s) for "
                f"{detail['schema']}.{detail['table']}; removed "
                f"{detail['duplicates_removed']} exact duplicate row(s).",
                run_id,
            )
            summary["imported"].append(
                {
                    key: value
                    for key, value in detail.items()
                    if key not in {"upload_id", "schema", "table"}
                }
            )
        summary["unsupported"] = unsupported
        if unsupported:
            summary["warnings"] = [
                f"{len(unsupported)} unsupported file(s) remain staged for mapping."
            ]
        else:
            summary["warnings"] = []
        return summary
    except asyncio.CancelledError:
        update_claimed_uploads(
            run_id,
            "Staged",
            "Pipeline was cancelled before staged rows finished importing.",
        )
        raise
    except StagedUploadError:
        update_claimed_uploads(
            run_id,
            "Staged",
            "Not imported because another staged file failed validation.",
        )
        raise
    except Exception as exc:
        logger.exception("Staged row append failed for pipeline run %s", run_id)
        detail = (
            "Warehouse rows were committed, but upload status tracking failed; "
            "rerun the pipeline to safely reapply and deduplicate them."
            if database_committed
            else "Append transaction failed; pipeline stopped without changing source tables."
        )
        update_claimed_uploads(
            run_id,
            "Staged",
            detail,
        )
        raise StagedUploadError(
            f"Staged append failed ({type(exc).__name__}); {detail}"
        ) from exc


async def _remove_exact_duplicates(connection, dataset):
    schema = f'"{dataset.schema}"'
    table = f'"{dataset.table}"'
    partition_columns = ", ".join(f'"{column}"' for column in dataset.dedupe_columns)
    command = await connection.execute(
        f"""
        DELETE FROM {schema}.{table} AS target
        USING (
            SELECT row_id
            FROM (
                SELECT ctid AS row_id,
                       ROW_NUMBER() OVER (
                           PARTITION BY {partition_columns}
                           ORDER BY ctid
                       ) AS duplicate_number
                FROM {schema}.{table}
            ) AS ranked
            WHERE duplicate_number > 1
        ) AS duplicates
        WHERE target.ctid = duplicates.row_id
        """
    )
    return int(command.rsplit(" ", 1)[-1])


async def _append_corporate_rows(connection, records):
    records_by_id = {}
    for record in records:
        transaction_id = record[0]
        previous = records_by_id.get(transaction_id)
        if previous is not None and previous != record:
            raise StagedUploadError(
                f"Conflicting corporate rows use transactionid {transaction_id}; "
                "resolve the conflict before importing."
            )
        records_by_id[transaction_id] = record

    unique_records = list(records_by_id.values())
    transaction_ids = [record[0] for record in unique_records]
    existing_rows = await connection.fetch(
        """SELECT transactionid, datekey, passengerkey, flightkey,
                  ticketprice, taxes, baggagefees, totalamount
           FROM public.factairlinesales_source1_corporate_raw
           WHERE transactionid = ANY($1::integer[])""",
        transaction_ids,
    )
    existing_by_id = {
        row["transactionid"]: tuple(
            row[column]
            for column in (
                "transactionid",
                "datekey",
                "passengerkey",
                "flightkey",
                "ticketprice",
                "taxes",
                "baggagefees",
                "totalamount",
            )
        )
        for row in existing_rows
    }

    new_records = []
    for record in unique_records:
        existing = existing_by_id.get(record[0])
        if existing is not None and existing != record:
            raise StagedUploadError(
                f"Corporate transactionid {record[0]} already exists with different "
                "values; resolve the conflict before importing."
            )
        if existing is None:
            new_records.append(record)

    if new_records:
        placeholders = ", ".join(f"${index}" for index in range(1, 9))
        await connection.executemany(
            f"""INSERT INTO public.factairlinesales_source1_corporate_raw
                (transactionid, datekey, passengerkey, flightkey,
                 ticketprice, taxes, baggagefees, totalamount)
                VALUES ({placeholders})
                ON CONFLICT (transactionid) DO NOTHING""",
            new_records,
        )
    return len(new_records)
