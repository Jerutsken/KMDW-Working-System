import asyncio
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

import asyncpg

from .config import settings

SOURCE_TABLES = (
    "airlines_raw",
    "flights_raw",
    "airports_raw",
    "passengers_raw",
    "travel_agency_sales_001.csv",
    "factairlinesales_source1_corporate_raw",
    "kafka_messages_airport_raw",
)

SALES_SUMMARY_SQL = """
SELECT transactions, ticket_revenue, total_amount
FROM mart.api_dashboard_sales_summary
"""

FLIGHT_STATUS_SUMMARY_SQL = """
SELECT events, delayed, cancelled, delay_minutes
FROM mart.api_dashboard_flight_status_summary
"""

QUALITY_SUMMARY_SQL = """
SELECT rejected_rows, logged_changes
FROM mart.api_dashboard_quality_summary
"""

REVENUE_BY_STATUS_SQL = """
SELECT status_name, sales, ticket_revenue, pct_of_ticket_revenue
FROM mart.api_dashboard_revenue_by_status
"""


class WarehouseNotConfigured(RuntimeError):
    """Raised when the separate read-only warehouse connection is missing."""


class WarehouseUnavailable(RuntimeError):
    """Raised when a read-only warehouse query cannot be completed."""


def _json_safe_record(record: Mapping[str, Any]) -> dict[str, Any]:
    return {
        key: str(value) if isinstance(value, Decimal) else value
        for key, value in record.items()
    }


async def _connect_read_only() -> asyncpg.Connection:
    try:
        return await asyncpg.connect(
            dsn=settings.warehouse_readonly_database_url,
            ssl="require",
            timeout=10,
            command_timeout=20,
            server_settings={"default_transaction_read_only": "on"},
        )
    except (asyncpg.PostgresError, OSError, asyncio.TimeoutError, ValueError) as exc:
        raise WarehouseUnavailable("Read-only warehouse connection failed") from exc


async def get_warehouse_summary() -> dict[str, Any]:
    if not settings.warehouse_readonly_database_url:
        raise WarehouseNotConfigured(
            "SUPABASE_READONLY_DB_URL is required for warehouse reporting."
        )

    connection = await _connect_read_only()
    try:
        async with connection.transaction(readonly=True):
            source_datasets = await connection.fetchval(
                """
                SELECT COUNT(*)
                FROM pg_catalog.pg_class AS relation
                JOIN pg_catalog.pg_namespace AS nsp
                  ON nsp.oid = relation.relnamespace
                WHERE nsp.nspname = 'public'
                  AND relation.relname = ANY($1::text[])
                  AND relation.relkind IN ('r', 'p')
                """,
                list(SOURCE_TABLES),
            )
            sales = await connection.fetchrow(SALES_SUMMARY_SQL)
            flight_status = await connection.fetchrow(FLIGHT_STATUS_SUMMARY_SQL)
            quality = await connection.fetchrow(QUALITY_SUMMARY_SQL)
            revenue_by_status = await connection.fetch(REVENUE_BY_STATUS_SQL)

        return {
            "source_datasets": source_datasets,
            "sales": _json_safe_record(sales),
            "flight_status": _json_safe_record(flight_status),
            "quality": _json_safe_record(quality),
            "revenue_by_status": [
                _json_safe_record(row) for row in revenue_by_status
            ],
        }
    except (asyncpg.PostgresError, OSError, asyncio.TimeoutError) as exc:
        raise WarehouseUnavailable("Read-only warehouse query failed") from exc
    finally:
        await connection.close()
