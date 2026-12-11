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
    start_pipeline_module,
    start_pipeline_run,
)

logger = logging.getLogger(__name__)

MODULES = [
 "00_audit", "01_airlines", "02_flights", "03_airports", "04_passengers",
 "05_agency", "06_corporate", "07_kafka_optional", "gold_04", "gold_05", "gold_06", "gold_07"
]
_lock = asyncio.Lock()


class PipelineRunFailure(RuntimeError):
    def __init__(self, run_id, status_code, message):
        super().__init__(message)
        self.run_id = run_id
        self.status_code = status_code

def catalog():
    return [{"name":n,"file":f"{n}.sql","available":(settings.sql_dir/f"{n}.sql").is_file()} for n in MODULES]

async def run_pipeline():
    init_db()
    run_id = create_pipeline_run()
    connection = None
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

            complete_pipeline_run(run_id)
            result = get_pipeline_run(run_id)
            if result is None:
                raise RuntimeError(f"Completed pipeline run {run_id} could not be loaded.")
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
        logger.exception("Pipeline run %s failed", run_id)
        raise PipelineRunFailure(
            run_id,
            500,
            f"Pipeline run failed ({error}); see run history or server logs.",
        ) from exc
    finally:
        if connection is not None:
            await connection.close()
