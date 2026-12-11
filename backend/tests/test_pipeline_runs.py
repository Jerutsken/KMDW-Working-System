import tempfile
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, patch

from fastapi.testclient import TestClient

from backend.app import main, pipeline, storage


class FakePipelineConnection:
    def __init__(self, fail=False):
        self.fail = fail
        self.closed = False
        self.executed_sql = None
        self.missing_sources = []
        self.lock_queries = []

    @asynccontextmanager
    async def transaction(self):
        yield

    async def execute(self, _sql):
        self.executed_sql = _sql
        if self.fail:
            raise RuntimeError("sensitive database detail")

    async def fetchval(self, sql):
        self.lock_queries.append(sql)
        if "missing_sources" in sql:
            return self.missing_sources
        return None

    async def close(self):
        self.closed = True


class PipelineRunStorageTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.database = Path(self.temp_dir.name) / "pipeline.sqlite3"
        self.settings_patch = patch.object(storage.settings, "sqlite_path", self.database)
        self.settings_patch.start()
        self.addCleanup(self.settings_patch.stop)
        storage.init_db()

    def test_run_and_module_outcomes_survive_new_connections(self):
        run_id = storage.create_pipeline_run()
        storage.start_pipeline_run(run_id)
        storage.start_pipeline_module(run_id, "gold_test")
        storage.finish_pipeline_module(run_id, "gold_test", "completed")
        storage.complete_pipeline_run(run_id)

        result = storage.get_pipeline_run(run_id)
        self.assertEqual(result["status"], "succeeded")
        self.assertIsNotNone(result["completed_at"])
        self.assertEqual(result["modules"][0]["module_name"], "gold_test")
        self.assertEqual(result["modules"][0]["status"], "completed")
        self.assertEqual(storage.count_pipeline_runs(), 1)

    def test_processing_completion_only_updates_uploads_from_that_run(self):
        first = storage.add_upload("first.csv", "first.csv", 10, ".csv")
        second = storage.add_upload("second.csv", "second.csv", 10, ".csv")
        storage.update_upload_status(first, "Imported", "loaded", 10)
        storage.update_upload_status(second, "Imported", "loaded", 11)

        storage.mark_imported_uploads_processed(11)

        uploads = {item["id"]: item for item in storage.list_uploads()}
        self.assertEqual(uploads[first]["status"], "Imported")
        self.assertEqual(uploads[second]["status"], "Processed")


class PipelineRunnerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.database = Path(self.temp_dir.name) / "pipeline.sqlite3"
        self.sql_dir = Path(self.temp_dir.name) / "sql"
        self.sql_dir.mkdir()
        (self.sql_dir / "test_module.sql").write_text("SELECT 1;", encoding="utf-8")
        self.db_patch = patch.object(storage.settings, "sqlite_path", self.database)
        self.sql_patch = patch.object(pipeline.settings, "sql_dir", self.sql_dir)
        self.url_patch = patch.object(pipeline.settings, "database_url", "postgresql://test")
        self.modules_patch = patch.object(pipeline, "MODULES", ["test_module"])
        self.db_patch.start()
        self.sql_patch.start()
        self.url_patch.start()
        self.modules_patch.start()
        self.addAsyncCleanup(self.db_patch.stop)
        self.addAsyncCleanup(self.sql_patch.stop)
        self.addAsyncCleanup(self.url_patch.stop)
        self.addAsyncCleanup(self.modules_patch.stop)

    async def test_successful_run_persists_module_completion(self):
        connection = FakePipelineConnection()
        with patch(
            "asyncpg.connect",
            new=AsyncMock(return_value=connection),
        ):
            result = await pipeline.run_pipeline()

        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(result["modules"][-1]["module_name"], "test_module")
        self.assertEqual(result["modules"][-1]["status"], "completed")
        self.assertEqual(connection.executed_sql, "SELECT 1;")
        self.assertEqual(result["ingestion"]["imported"], [])
        self.assertEqual(len(connection.lock_queries), 3)
        self.assertTrue(connection.closed)

    async def test_failed_module_is_recorded_without_database_error_detail(self):
        connection = FakePipelineConnection(fail=True)
        with patch(
            "asyncpg.connect",
            new=AsyncMock(return_value=connection),
        ):
            with self.assertRaises(pipeline.PipelineRunFailure) as raised:
                await pipeline.run_pipeline()

        result = storage.get_pipeline_run(raised.exception.run_id)
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["modules"][-1]["module_name"], "test_module")
        self.assertEqual(result["modules"][-1]["status"], "failed")
        self.assertEqual(result["modules"][-1]["detail"], "RuntimeError")
        self.assertEqual(result["error"], "test_module: RuntimeError")
        self.assertNotIn("sensitive database detail", str(result))
        self.assertTrue(connection.closed)

    async def test_empty_required_sources_stop_before_running_sql(self):
        connection = FakePipelineConnection()
        connection.missing_sources = ["public.airports_raw"]
        with patch(
            "asyncpg.connect",
            new=AsyncMock(return_value=connection),
        ):
            with self.assertRaises(pipeline.PipelineRunFailure) as raised:
                await pipeline.run_pipeline()

        result = storage.get_pipeline_run(raised.exception.run_id)
        self.assertEqual(raised.exception.status_code, 422)
        self.assertIn("public.airports_raw", str(raised.exception))
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["modules"][-1]["module_name"], "source_preflight")
        self.assertEqual(result["modules"][-1]["status"], "failed")
        self.assertIsNone(connection.executed_sql)


class PipelineHistoryApiTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        root = Path(self.temp_dir.name)
        self.patches = [
            patch.object(main.settings, "sqlite_path", root / "pipeline.sqlite3"),
            patch.object(main.settings, "upload_dir", root / "uploads"),
            patch.object(main.settings, "auth_required", False),
        ]
        for active_patch in self.patches:
            active_patch.start()
            self.addCleanup(active_patch.stop)

    def test_history_and_detail_routes_return_persisted_run_data(self):
        with TestClient(main.app) as client:
            run_id = storage.create_pipeline_run()
            response = client.get("/api/v1/pipeline/runs")
            detail = client.get(f"/api/v1/pipeline/runs/{run_id}")
            missing = client.get("/api/v1/pipeline/runs/999")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["items"][0]["run_id"], run_id)
        self.assertEqual(detail.json()["status"], "queued")
        self.assertEqual(missing.status_code, 404)

    def test_file_route_reports_staged_count_and_status_details(self):
        with TestClient(main.app) as client:
            upload_id = storage.add_upload("unknown.csv", "unknown.csv", 10, ".csv")
            storage.update_upload_status(
                upload_id,
                "Staged",
                "Unsupported file type or CSV headers.",
            )
            response = client.get("/api/v1/files")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["total"], 1)
        self.assertEqual(response.json()["staged"], 1)
        self.assertEqual(
            response.json()["items"][0]["status_detail"],
            "Unsupported file type or CSV headers.",
        )


if __name__ == "__main__":
    unittest.main()
