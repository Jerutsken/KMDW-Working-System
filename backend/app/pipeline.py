from pathlib import Path
import asyncio
from .config import settings

# Ordered pipeline contract captured from prior project discussion; exact SQL must be supplied by project owners.
MODULES=[
 "00_audit", "01_airlines", "02_flights", "03_airports", "04_passengers",
 "05_agency", "06_corporate", "07_kafka_optional", "gold_04", "gold_05", "gold_06", "gold_07"
]
_lock=asyncio.Lock()

def catalog():
    return [{"name":n,"file":f"{n}.sql","available":(settings.sql_dir/f"{n}.sql").is_file()} for n in MODULES]

async def run_pipeline():
    absent=[m["file"] for m in catalog() if not m["available"] and m["name"]!="07_kafka_optional"]
    if absent:
        raise RuntimeError("Cleaning SQL modules are missing: "+", ".join(absent)+". Add the group's original scripts; no transformations are fabricated.")
    if not settings.database_url:
        raise RuntimeError("SUPABASE_DB_URL is not configured (direct PostgreSQL connection required for DDL).")
    import asyncpg
    async with _lock:
        conn=await asyncpg.connect(settings.database_url)
        results=[]
        try:
            for m in MODULES:
                path=settings.sql_dir/f"{m}.sql"
                if not path.exists():
                    if m=="07_kafka_optional": results.append({"module":m,"status":"skipped","reason":"optional module absent"});continue
                    raise RuntimeError(f"Required module missing: {path.name}")
                sql=path.read_text(encoding="utf-8").strip()
                if not sql or all(line.lstrip().startswith("--") or not line.strip() for line in sql.splitlines()):
                    raise RuntimeError(f"Module {path.name} is a placeholder, not executable SQL.")
                async with conn.transaction():
                    await conn.execute(sql)
                results.append({"module":m,"status":"completed"})
            return results
        finally:
            await conn.close()
