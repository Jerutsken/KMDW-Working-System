import csv
import tempfile
import unittest
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from backend.app import staged_ingestion, storage


class FakeImportConnection:
    def __init__(self):
        self.truncated = []
        self.copied = []

    @asynccontextmanager
    async def transaction(self):
        yield

    async def execute(self, query):
        self.truncated.append(query)

    async def copy_records_to_table(self, table, schema_name, records, columns):
        self.copied.append((schema_name, table, records, columns))


class StagedIngestionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        root = Path(self.temp_dir.name)
        self.upload_dir = root / "uploads"
        self.upload_dir.mkdir()
        self.database = root / "activity.sqlite3"
        self.patches = [
            patch.object(storage.settings, "sqlite_path", self.database),
            patch.object(staged_ingestion.settings, "upload_dir", self.upload_dir),
        ]
        for active_patch in self.patches:
            active_patch.start()
            self.addCleanup(active_patch.stop)
        storage.init_db()

    def stage_file(self, name, content):
        stored_name = f"staged-{name}"
        path = self.upload_dir / stored_name
        path.write_text(content, encoding="utf-8", newline="")
        upload_id = storage.add_upload(name, stored_name, path.stat().st_size, path.suffix)
        return upload_id

    async def test_airport_snapshot_repairs_unquoted_comma_and_replaces_raw_source(self):
        upload_id = self.stage_file(
            "airports.csv",
            "AirportKey,AirportName,City,Country\n"
            "OSL,Oslo Airport, Gardermoen,Oslo,Norway\n"
            "SFO,San Francisco International Airport,San Francisco,United States\n",
        )
        connection = FakeImportConnection()

        result = await staged_ingestion.ingest_staged_uploads(connection, 11)

        self.assertEqual(result["imported"][0]["dataset"], "airports")
        self.assertEqual(result["imported"][0]["rows"], 2)
        self.assertEqual(
            connection.copied[0][2][0],
            ("OSL", "Oslo Airport, Gardermoen", "Oslo", "Norway"),
        )
        self.assertEqual(
            connection.truncated,
            ['TRUNCATE TABLE "public"."airports_raw"'],
        )
        upload = storage.list_uploads()[0]
        self.assertEqual(upload["id"], upload_id)
        self.assertEqual(upload["status"], "Imported")
        self.assertIn("full snapshot", upload["status_detail"])

    async def test_unsupported_file_remains_staged_for_mapping(self):
        upload_id = self.stage_file("notes.json", '{"message":"not a staged CSV"}')
        connection = FakeImportConnection()

        result = await staged_ingestion.ingest_staged_uploads(connection, 12)

        self.assertEqual(result["imported"], [])
        self.assertEqual(result["unsupported"], ["notes.json"])
        self.assertEqual(connection.copied, [])
        upload = storage.list_uploads()[0]
        self.assertEqual(upload["id"], upload_id)
        self.assertEqual(upload["status"], "Staged")
        self.assertIn("Unsupported", upload["status_detail"])

    async def test_malformed_supported_csv_fails_without_copying(self):
        upload_id = self.stage_file(
            "airlines.csv",
            "AirlineKey,AirlineName,Alliance\nAF,Air France\n",
        )
        connection = FakeImportConnection()

        with self.assertRaises(staged_ingestion.StagedUploadError):
            await staged_ingestion.ingest_staged_uploads(connection, 13)

        self.assertEqual(connection.copied, [])
        upload = storage.list_uploads()[0]
        self.assertEqual(upload["id"], upload_id)
        self.assertEqual(upload["status"], "Failed")
        self.assertIn("row 2", upload["status_detail"])

    async def test_other_malformed_airport_rows_are_not_repaired_heuristically(self):
        path = self.upload_dir / "malformed-airports.csv"
        path.write_text(
            "AirportKey,AirportName,City,Country\n"
            "ABC,Airport,Name,City,Country\n",
            encoding="utf-8",
            newline="",
        )

        with self.assertRaisesRegex(
            staged_ingestion.StagedUploadError,
            "expected 4 fields",
        ):
            staged_ingestion.DATASETS_BY_HEADERS[
                ("AirportKey", "AirportName", "City", "Country")
            ].reader(path)

    async def test_corporate_csv_converts_source_values_to_target_types(self):
        path = self.upload_dir / "corporate.csv"
        with path.open("w", encoding="utf-8", newline="") as output:
            writer = csv.writer(output)
            writer.writerow(
                [
                    "transactionid",
                    "datekey",
                    "passengerkey",
                    "flightkey",
                    "ticketprice",
                    "taxes",
                    "baggagefees",
                    "totalamount",
                ]
            )
            writer.writerow([1, 20261211, "P1", "AF023", "100.25", "10", "", "110.25"])

        records = staged_ingestion._read_corporate_rows(path)

        self.assertEqual(records[0], (1, 20261211, "P1", "AF023", Decimal("100.25"), Decimal("10"), None, Decimal("110.25")))


if __name__ == "__main__":
    unittest.main()
