import unittest
from contextlib import asynccontextmanager
from decimal import Decimal
from unittest.mock import AsyncMock, patch

from backend.app import warehouse


class FakeConnection:
    def __init__(self):
        self.transaction_readonly = False
        self.closed = False

    @asynccontextmanager
    async def transaction(self, *, readonly=False):
        self.transaction_readonly = readonly
        yield

    async def fetchval(self, query, *args):
        return 7

    async def fetchrow(self, query):
        if query == warehouse.SALES_SUMMARY_SQL:
            return {
                "transactions": 400,
                "ticket_revenue": Decimal("261270.00"),
                "total_amount": Decimal("298377.00"),
            }
        if query == warehouse.FLIGHT_STATUS_SUMMARY_SQL:
            return {
                "events": 970,
                "delayed": 296,
                "cancelled": 31,
                "delay_minutes": 12105,
            }
        return {"rejected_rows": 10, "logged_changes": 1752}

    async def fetch(self, query):
        return [
            {
                "status_name": "On Time",
                "sales": 67,
                "ticket_revenue": Decimal("42670.00"),
                "pct_of_ticket_revenue": Decimal("16.33"),
            }
        ]

    async def close(self):
        self.closed = True


class WarehouseSummaryTests(unittest.IsolatedAsyncioTestCase):
    async def test_summary_uses_read_only_transaction_and_preserves_money(self):
        connection = FakeConnection()
        connect = AsyncMock(return_value=connection)
        with (
            patch.object(
                warehouse.settings,
                "warehouse_readonly_database_url",
                "postgresql://readonly:secret@example.test/postgres",
            ),
            patch.object(warehouse.asyncpg, "connect", connect),
        ):
            result = await warehouse.get_warehouse_summary()

        self.assertTrue(connection.transaction_readonly)
        self.assertTrue(connection.closed)
        self.assertEqual(result["source_datasets"], 7)
        self.assertEqual(result["sales"]["ticket_revenue"], "261270.00")
        self.assertEqual(result["quality"]["rejected_rows"], 10)
        self.assertEqual(result["revenue_by_status"][0]["ticket_revenue"], "42670.00")
        self.assertEqual(
            connect.await_args.kwargs["server_settings"],
            {"default_transaction_read_only": "on"},
        )

    def test_api_reads_only_aggregate_mart_objects(self):
        self.assertIn("mart.api_dashboard_sales_summary", warehouse.SALES_SUMMARY_SQL)
        self.assertIn(
            "mart.api_dashboard_flight_status_summary",
            warehouse.FLIGHT_STATUS_SUMMARY_SQL,
        )
        self.assertIn(
            "mart.api_dashboard_quality_summary",
            warehouse.QUALITY_SUMMARY_SQL,
        )
        self.assertIn(
            "mart.api_dashboard_revenue_by_status",
            warehouse.REVENUE_BY_STATUS_SQL,
        )
        self.assertNotIn("dw.", warehouse.SALES_SUMMARY_SQL)
        self.assertNotIn("dw.", warehouse.FLIGHT_STATUS_SUMMARY_SQL)
        self.assertNotIn("stg.", warehouse.QUALITY_SUMMARY_SQL)

    async def test_missing_read_only_connection_is_explicit(self):
        with (
            patch.object(warehouse.settings, "warehouse_readonly_database_url", ""),
            patch.object(warehouse.asyncpg, "connect", new=AsyncMock()) as connect,
        ):
            with self.assertRaises(warehouse.WarehouseNotConfigured):
                await warehouse.get_warehouse_summary()

        connect.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
