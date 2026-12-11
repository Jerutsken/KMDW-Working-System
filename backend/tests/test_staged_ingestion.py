import csv
import tempfile
import unittest
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from backend.app import staged_ingestion, storage


class FakeImportConnection:
    def __init__(self, maximum_sequence=0, duplicate_delete_count=0, existing_corporate=None):
        self.maximum_sequence = maximum_sequence
        self.duplicate_delete_count = duplicate_delete_count
        self.existing_corporate = existing_corporate or []
        self.copied = []
        self.executed = []
        self.inserted_corporate = []

    @asynccontextmanager
    async def transaction(self):
        yield

    async def execute(self, query):
        self.executed.append(query)
        if query.lstrip().startswith("DELETE FROM"):
            return f"DELETE {self.duplicate_delete_count}"
        return "OK"

    async def fetchval(self, _query):
        return self.maximum_sequence

    async def fetch(self, _query, _transaction_ids):
        return self.existing_corporate

    async def copy_records_to_table(self, table, schema_name, records, columns):
        self.copied.append((schema_name, table, records, columns))

    async def executemany(self, _query, records):
        self.inserted_corporate.extend(records)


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

    async def test_airport_csv_appends_and_removes_exact_duplicates(self):
        upload_id = self.stage_file(
            "airports.csv",
            "AirportKey,AirportName,City,Country\n"
            "OSL,Oslo Airport, Gardermoen,Oslo,Norway\n"
            "SFO,San Francisco International Airport,San Francisco,United States\n",
        )
        connection = FakeImportConnection(duplicate_delete_count=1)

        result = await staged_ingestion.ingest_staged_uploads(connection, 11)

        self.assertEqual(result["imported"][0]["dataset"], "airports")
        self.assertEqual(result["imported"][0]["rows"], 2)
        self.assertEqual(result["imported"][0]["duplicates_removed"], 1)
        self.assertEqual(
            connection.copied[0][2][0],
            ("OSL", "Oslo Airport, Gardermoen", "Oslo", "Norway"),
        )
        self.assertFalse(any("TRUNCATE" in query for query in connection.executed))
        self.assertIn('"AirportKey", "AirportName", "City", "Country"', connection.executed[0])
        upload = storage.list_uploads()[0]
        self.assertEqual(upload["id"], upload_id)
        self.assertEqual(upload["status"], "Imported")
        self.assertIn("Processed 2 input row(s)", upload["status_detail"])
        self.assertIn("1 exact duplicate", upload["status_detail"])

    async def test_multiple_uploads_for_the_same_dataset_are_appended(self):
        self.stage_file(
            "airlines-1.csv",
            "AirlineKey,AirlineName,Alliance\nAF,Air France,SkyTeam\n",
        )
        self.stage_file(
            "airlines-2.csv",
            "AirlineKey,AirlineName,Alliance\nKL,KLM,SkyTeam\n",
        )
        connection = FakeImportConnection()

        result = await staged_ingestion.ingest_staged_uploads(connection, 11)

        self.assertEqual(len(result["imported"]), 2)
        self.assertEqual(
            [copy[2][0] for copy in connection.copied],
            [
                ("AF", "Air France", "SkyTeam"),
                ("KL", "KLM", "SkyTeam"),
            ],
        )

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

    async def test_passenger_append_offsets_primary_key_and_dedupes_on_original_line(self):
        self.stage_file(
            "passengers.csv",
            'lineno,line\n1,"""P12"",""Taylor"",""taylor@example.test"",""Gold"""\n',
        )
        connection = FakeImportConnection(maximum_sequence=50)

        await staged_ingestion.ingest_staged_uploads(connection, 14)

        self.assertEqual(connection.copied[0][2][0][0], 51)
        self.assertIn(
            "PARTITION BY \"line\"",
            connection.executed[0],
        )

    async def test_corporate_duplicate_transaction_is_not_appended_twice(self):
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
            writer.writerow([1, 20261211, "P1", "AF023", "100.25", "10", "", "110.25"])
        self.stage_file("corporate.csv", path.read_text(encoding="utf-8"))
        row = {
            "transactionid": 1,
            "datekey": 20261211,
            "passengerkey": "P1",
            "flightkey": "AF023",
            "ticketprice": Decimal("100.25"),
            "taxes": Decimal("10"),
            "baggagefees": None,
            "totalamount": Decimal("110.25"),
        }
        connection = FakeImportConnection(existing_corporate=[row])

        result = await staged_ingestion.ingest_staged_uploads(connection, 15)

        self.assertEqual(result["imported"][0]["duplicates_removed"], 2)
        self.assertEqual(connection.inserted_corporate, [])

    async def test_conflicting_corporate_transaction_id_stops_import(self):
        connection = FakeImportConnection(
            existing_corporate=[
                {
                    "transactionid": 1,
                    "datekey": 20261210,
                    "passengerkey": "P1",
                    "flightkey": "AF023",
                    "ticketprice": Decimal("100.25"),
                    "taxes": Decimal("10"),
                    "baggagefees": None,
                    "totalamount": Decimal("110.25"),
                }
            ]
        )
        incoming = (
            1,
            20261211,
            "P1",
            "AF023",
            Decimal("100.25"),
            Decimal("10"),
            None,
            Decimal("110.25"),
        )

        with self.assertRaisesRegex(staged_ingestion.StagedUploadError, "different values"):
            await staged_ingestion._append_corporate_rows(connection, [incoming])

        self.assertEqual(connection.inserted_corporate, [])


if __name__ == "__main__":
    unittest.main()
