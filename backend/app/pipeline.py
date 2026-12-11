import asyncio
import logging
from .config import settings
from .storage import (
    complete_pipeline_run,
    create_pipeline_run,
    fail_pipeline_run,
    finish_pipeline_module,
    get_pipeline_run,
    init_db,
    mark_imported_uploads_processed,
    note_imported_uploads_pipeline_failure,
    start_pipeline_module,
    start_pipeline_run,
)
from .staged_ingestion import StagedUploadError, ingest_staged_uploads

logger = logging.getLogger(__name__)

MODULES = [
 "00_audit", "01_airlines", "02_flights", "03_airports", "04_passengers",
 "05_agency", "06_corporate", "07_kafka_optional", "gold_04", "gold_05", "gold_06", "gold_07"
]
_lock = asyncio.Lock()
_DATABASE_LOCK_KEY = 1263357015


class PipelineRunFailure(RuntimeError):
    def __init__(self, run_id, status_code, message):
        super().__init__(message)
        self.run_id = run_id
        self.status_code = status_code


class MissingRequiredSources(ValueError):
    pass


SOURCE_PREFLIGHT_SQL = """
SELECT ARRAY_REMOVE(ARRAY[
    CASE WHEN (SELECT COUNT(*) FROM public.airlines_raw) = 0 THEN 'public.airlines_raw' END,
    CASE WHEN (SELECT COUNT(*) FROM public.flights_raw) = 0 THEN 'public.flights_raw' END,
    CASE WHEN (SELECT COUNT(*) FROM public.airports_raw) = 0 THEN 'public.airports_raw' END,
    CASE WHEN (SELECT COUNT(*) FROM public."travel_agency_sales_001.csv") = 0
         THEN 'public.travel_agency_sales_001.csv' END,
    CASE WHEN (SELECT COUNT(*) FROM public.factairlinesales_source1_corporate_raw) = 0
         THEN 'public.factairlinesales_source1_corporate_raw' END,
    CASE WHEN (SELECT COUNT(*) FROM bronze.passenger_raw_lines) = 0
         THEN 'bronze.passenger_raw_lines' END,
    CASE WHEN (SELECT COUNT(*) FROM bronze.kafka_raw_history) = 0
         THEN 'bronze.kafka_raw_history' END
], NULL) AS missing_sources
"""


def catalog():
    return [{"name":n,"file":f"{n}.sql","available":(settings.sql_dir/f"{n}.sql").is_file()} for n in MODULES]

async def run_pipeline():
    init_db()
    run_id = create_pipeline_run()
    connection = None
    advisory_lock_acquired = False
    active_module = None
    try:
        absent = [
            module["file"]
            for module in catalog()
            if not module["available"] and module["name"] != "07_kafka_optional"
        ]
        if absent:
            message = "Cleaning SQL modules are missing: " + ", ".join(absent)
            fail_pipeline_run(run_id, message)
            raise PipelineRunFailure(run_id, 409, message)
        if not settings.database_url:
            message = "SUPABASE_DB_URL is not configured (direct PostgreSQL connection required for DDL)."
            fail_pipeline_run(run_id, message)
            raise PipelineRunFailure(run_id, 409, message)

        async with _lock:
            start_pipeline_run(run_id)
            import asyncpg

            connection = await asyncpg.connect(settings.database_url)
            await connection.fetchval(
                f"SELECT pg_advisory_lock({_DATABASE_LOCK_KEY})"
            )
            advisory_lock_acquired = True
            active_module = "staged_ingestion"
            start_pipeline_module(run_id, active_module)
            ingestion = await ingest_staged_uploads(connection, run_id)
            finish_pipeline_module(
                run_id,
                active_module,
                "completed",
                f"Appended {len(ingestion['imported'])} staged file(s); "
                f"{len(ingestion['unsupported'])} unsupported file(s).",
            )
            active_module = None

            active_module = "source_preflight"
            start_pipeline_module(run_id, active_module)
            missing_sources = await connection.fetchval(SOURCE_PREFLIGHT_SQL)
            if missing_sources:
                raise MissingRequiredSources(
                    "Required warehouse sources are empty: "
                    + ", ".join(missing_sources)
                    + "."
                )
            finish_pipeline_module(run_id, active_module, "completed")
            active_module = None

            for module in MODULES:
                active_module = module
                start_pipeline_module(run_id, module)
                path = settings.sql_dir / f"{module}.sql"
                if not path.exists():
                    if module == "07_kafka_optional":
                        finish_pipeline_module(
                            run_id,
                            module,
                            "skipped",
                            "Optional module is not present.",
                        )
                        active_module = None
                        continue
                    raise RuntimeError(f"Required module missing: {path.name}")
                sql = path.read_text(encoding="utf-8").strip()
                if not sql or all(
                    line.lstrip().startswith("--") or not line.strip()
                    for line in sql.splitlines()
                ):
                    raise RuntimeError(f"Module {path.name} is a placeholder, not executable SQL.")
                async with connection.transaction():
                    await connection.execute(sql)
                finish_pipeline_module(run_id, module, "completed")
                active_module = None

            mark_imported_uploads_processed(run_id)
            complete_pipeline_run(run_id)
            result = get_pipeline_run(run_id)
            if result is None:
                raise RuntimeError(f"Completed pipeline run {run_id} could not be loaded.")
            result["ingestion"] = ingestion
            return result
    except PipelineRunFailure:
        raise
    except asyncio.CancelledError:
        if active_module:
            finish_pipeline_module(
                run_id,
                active_module,
                "failed",
                "Pipeline task was cancelled.",
            )
        fail_pipeline_run(run_id, "Pipeline task was cancelled.")
        if active_module != "staged_ingestion":
            note_imported_uploads_pipeline_failure(
                run_id,
                "Snapshot imported; pipeline was cancelled before rebuilding finished.",
            )
        raise
    except Exception as exc:
        if active_module:
            finish_pipeline_module(
                run_id,
                active_module,
                "failed",
                type(exc).__name__,
            )
        error = f"{active_module or 'pipeline'}: {type(exc).__name__}"
        fail_pipeline_run(run_id, error)
        if active_module != "staged_ingestion":
            note_imported_uploads_pipeline_failure(
                run_id,
                f"Appended rows; pipeline stopped at {active_module or 'pipeline'}.",
            )
        logger.exception("Pipeline run %s failed", run_id)
        if isinstance(exc, (StagedUploadError, MissingRequiredSources)):
            raise PipelineRunFailure(run_id, 422, str(exc)) from exc
        raise PipelineRunFailure(
            run_id,
            500,
            f"Pipeline run failed ({error}); see run history or server logs.",
        ) from exc
    finally:
        if connection is not None:
            if advisory_lock_acquired:
                try:
                    await connection.fetchval(
                        f"SELECT pg_advisory_unlock({_DATABASE_LOCK_KEY})"
                    )
                except Exception:
                    logger.exception(
                        "Could not release the database pipeline lock; closing the connection."
                    )
            await connection.close()
