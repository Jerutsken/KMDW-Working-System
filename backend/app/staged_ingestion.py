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
        raise StagedUploadError("CSV contains no data records; refusing to replace the source.")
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

        dataset_uploads = {}
        for item in prepared:
            dataset_uploads.setdefault(item.dataset.key, []).append(item)
        duplicates = [
            item
            for items in dataset_uploads.values()
            if len(items) > 1
            for item in items
        ]
        if duplicates:
            names = ", ".join(item.filename for item in duplicates)
            for item in duplicates:
                update_upload_status(
                    item.upload_id,
                    "Failed",
                    "Multiple staged snapshots target the same source; import one file at a time.",
                    run_id,
                )
            raise StagedUploadError(f"Ambiguous duplicate snapshots: {names}.")

        if prepared:
            async with connection.transaction():
                for item in prepared:
                    dataset = item.dataset
                    await connection.execute(
                        f'TRUNCATE TABLE "{dataset.schema}"."{dataset.table}"'
                    )
                    await connection.copy_records_to_table(
                        dataset.table,
                        schema_name=dataset.schema,
                        records=item.records,
                        columns=dataset.columns,
                    )
            database_committed = True

        for item in prepared:
            update_upload_status(
                item.upload_id,
                "Imported",
                f"Loaded {len(item.records)} records into {item.dataset.schema}.{item.dataset.table} as a full snapshot.",
                run_id,
            )
            summary["imported"].append(
                {
                    "filename": item.filename,
                    "dataset": item.dataset.key,
                    "rows": len(item.records),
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
            "Pipeline was cancelled before this snapshot finished importing.",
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
        logger.exception("Staged snapshot import failed for pipeline run %s", run_id)
        detail = (
            "Warehouse snapshots were committed, but upload status tracking failed; "
            "rerun the pipeline to safely reapply the snapshots."
            if database_committed
            else "Snapshot import transaction failed; pipeline stopped without replacing sources."
        )
        update_claimed_uploads(
            run_id,
            "Staged",
            detail,
        )
        raise StagedUploadError(
            f"Staged snapshot import failed ({type(exc).__name__}); {detail}"
        ) from exc
