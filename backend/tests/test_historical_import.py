import csv
import json
import tempfile
import unittest
from pathlib import Path

from backend.app.import_historical_sources import (
    read_kafka_messages,
    read_passengers,
    validate_target,
)


class HistoricalImportTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.root = Path(self.temp_dir.name)

    def test_passenger_import_keeps_original_line_and_parses_quoted_fields(self):
        path = self.root / "passengers.csv"
        line = '"P12","Taylor, Jr.","taylor@example.test","Gold"'
        with path.open("w", encoding="utf-8", newline="") as output:
            writer = csv.writer(output)
            writer.writerow(["lineno", "line"])
            writer.writerow([2, line])
            writer.writerow([3, "P13"])

        records = read_passengers(path)

        self.assertEqual(records[0], (2, line, "P12", "Taylor, Jr.", "taylor@example.test", "Gold", 4))
        self.assertEqual(records[1], (3, "P13", "P13", None, None, None, 1))

    def test_kafka_import_keeps_exact_json_text_and_extracts_fields(self):
        path = self.root / "kafka.csv"
        message = json.dumps(
            {
                "event_id": "event-1",
                "flight_id": "AF023",
                "flight_date": "2026-12-11",
                "status": "Delayed",
                "delay_minutes": 12,
                "update_time": "2026-12-11T14:00:00Z",
            },
            separators=(",", ":"),
        )
        with path.open("w", encoding="utf-8", newline="") as output:
            writer = csv.writer(output)
            writer.writerow(["msg"])
            writer.writerow([message])

        record = read_kafka_messages(path)[0]

        self.assertEqual(record[0], 1)
        self.assertEqual(record[1], message)
        self.assertEqual(record[2], "event-1")

    def test_database_target_must_match_current_project_api_url(self):
        with self.assertRaises(RuntimeError):
            validate_target(
                {
                    "SUPABASE_URL": "https://currentproject.supabase.co",
                    "SUPABASE_DB_URL": "postgresql://postgres.oldproject@db.oldproject.supabase.co/postgres",
                }
            )


if __name__ == "__main__":
    unittest.main()
