import unittest
from contextlib import asynccontextmanager
from datetime import date, datetime, timezone

from backend.app.kafka_ingest import parse_payload, persist_message


class FakeConnection:
    def __init__(self, result="INSERT 0 1"):
        self.result = result
        self.query = None
        self.args = None
        self.transaction_started = False

    @asynccontextmanager
    async def transaction(self):
        self.transaction_started = True
        yield

    async def execute(self, query, *args):
        self.query = query
        self.args = args
        return self.result


class KafkaPayloadTests(unittest.TestCase):
    def test_valid_event_extracts_fields_and_preserves_original_bytes(self):
        raw = (
            b'{"event_id":"evt-1","flight_id":"AF023",'
            b'"flight_date":"2026-12-11","status":"Delayed",'
            b'"delay_minutes":"12","update_time":"2026-12-11T14:00:00Z"}'
        )

        result = parse_payload(raw)

        self.assertEqual(result["raw_payload"], raw)
        self.assertEqual(result["event_id"], "evt-1")
        self.assertEqual(result["flight_date"], date(2026, 12, 11))
        self.assertEqual(result["delay_minutes"], 12)
        self.assertEqual(
            result["update_time"],
            datetime(2026, 12, 11, 14, 0, tzinfo=timezone.utc),
        )

    def test_malformed_payload_is_retained_for_later_quality_review(self):
        raw = b"\xffnot-json"

        result = parse_payload(raw)

        self.assertEqual(result["raw_payload"], raw)
        self.assertIsNone(result["event_id"])
        self.assertIsNone(result["flight_date"])
        self.assertIsNone(result["delay_minutes"])

    def test_invalid_typed_fields_are_null_not_ingestion_failures(self):
        result = parse_payload(
            b'{"event_id":"evt-2","flight_date":"2026-99-99",'
            b'"delay_minutes":"999999999999","update_time":"not-a-time"}'
        )

        self.assertEqual(result["event_id"], "evt-2")
        self.assertIsNone(result["flight_date"])
        self.assertIsNone(result["delay_minutes"])
        self.assertIsNone(result["update_time"])


class KafkaPersistenceTests(unittest.IsolatedAsyncioTestCase):
    async def test_persistence_is_transactional_and_uses_kafka_offset_identity(self):
        connection = FakeConnection()
        raw = b'{"event_id":"evt-1"}'

        inserted = await persist_message(
            connection,
            "flight-status-events",
            2,
            17,
            b"evt-1",
            raw,
        )

        self.assertTrue(inserted)
        self.assertTrue(connection.transaction_started)
        self.assertIn("ON CONFLICT (topic, partition_id, offset_id) DO NOTHING", connection.query)
        self.assertEqual(connection.args[:5], ("flight-status-events", 2, 17, b"evt-1", raw))

    async def test_duplicate_offset_is_reported_as_not_inserted(self):
        connection = FakeConnection(result="INSERT 0 0")

        inserted = await persist_message(
            connection,
            "flight-status-events",
            2,
            17,
            None,
            b"{}",
        )

        self.assertFalse(inserted)


if __name__ == "__main__":
    unittest.main()
