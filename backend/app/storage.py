import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from .config import settings

@contextmanager
def connect():
    settings.sqlite_path.parent.mkdir(parents=True, exist_ok=True)
    connection=sqlite3.connect(settings.sqlite_path)
    try:
        connection.row_factory=sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        with connection:
            yield connection
    finally:
        connection.close()

def init_db():
    with connect() as c:
        c.execute("""CREATE TABLE IF NOT EXISTS uploads(
            id INTEGER PRIMARY KEY AUTOINCREMENT, original_name TEXT NOT NULL,
            stored_name TEXT NOT NULL, size_bytes INTEGER NOT NULL,
            extension TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'Staged',
            created_at TEXT NOT NULL, status_detail TEXT,
            pipeline_run_id INTEGER)""")
        c.execute("""CREATE TABLE IF NOT EXISTS pipeline_runs(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            status TEXT NOT NULL CHECK(status IN ('queued','running','succeeded','failed')),
            started_at TEXT NOT NULL,
            completed_at TEXT,
            error TEXT)""")
        c.execute("""CREATE TABLE IF NOT EXISTS pipeline_run_modules(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id INTEGER NOT NULL REFERENCES pipeline_runs(id) ON DELETE CASCADE,
            module_name TEXT NOT NULL,
            status TEXT NOT NULL CHECK(status IN ('running','completed','skipped','failed')),
            started_at TEXT NOT NULL,
            completed_at TEXT,
            detail TEXT,
            UNIQUE(run_id, module_name))""")
        upload_columns = {
            row["name"] for row in c.execute("PRAGMA table_info(uploads)").fetchall()
        }
        if "status_detail" not in upload_columns:
            c.execute("ALTER TABLE uploads ADD COLUMN status_detail TEXT")
        if "pipeline_run_id" not in upload_columns:
            c.execute("ALTER TABLE uploads ADD COLUMN pipeline_run_id INTEGER")

def add_upload(original, stored, size, ext):
    with connect() as c:
        cur=c.execute("INSERT INTO uploads(original_name,stored_name,size_bytes,extension,status,created_at) VALUES(?,?,?,?,?,?)",
            (original,stored,size,ext,"Staged",datetime.now(timezone.utc).isoformat()))
        return cur.lastrowid

def list_uploads(limit=100):
    with connect() as c:
        return [dict(r) for r in c.execute("SELECT * FROM uploads ORDER BY id DESC LIMIT ?",(limit,)).fetchall()]

def claim_staged_uploads(run_id):
    with connect() as c:
        c.execute("BEGIN IMMEDIATE")
        uploads = c.execute(
            "SELECT * FROM uploads WHERE status='Staged' ORDER BY id"
        ).fetchall()
        for upload in uploads:
            c.execute(
                """UPDATE uploads
                   SET status='Processing', status_detail=NULL, pipeline_run_id=?
                   WHERE id=? AND status='Staged'""",
                (run_id, upload["id"]),
            )
        return [dict(upload) for upload in uploads]

def update_upload_status(upload_id, status, detail=None, pipeline_run_id=None):
    with connect() as c:
        c.execute(
            """UPDATE uploads
               SET status=?, status_detail=?, pipeline_run_id=COALESCE(?, pipeline_run_id)
               WHERE id=?""",
            (status, detail, pipeline_run_id, upload_id),
        )

def update_claimed_uploads(run_id, status, detail=None):
    with connect() as c:
        c.execute(
            """UPDATE uploads SET status=?, status_detail=?
               WHERE pipeline_run_id=? AND status='Processing'""",
            (status, detail, run_id),
        )

def mark_imported_uploads_processed(run_id):
    with connect() as c:
        c.execute(
            """UPDATE uploads SET status='Processed', status_detail=NULL
               WHERE pipeline_run_id=? AND status='Imported'""",
            (run_id,),
        )

def note_imported_uploads_pipeline_failure(run_id, detail):
    with connect() as c:
        c.execute(
            """UPDATE uploads SET status_detail=?
               WHERE pipeline_run_id=? AND status='Imported'""",
            (detail, run_id),
        )

def count_uploads():
    with connect() as c:
        return c.execute("SELECT COUNT(*) FROM uploads").fetchone()[0]

def count_staged_uploads():
    with connect() as c:
        return c.execute(
            "SELECT COUNT(*) FROM uploads WHERE status='Staged'"
        ).fetchone()[0]

def create_pipeline_run():
    with connect() as c:
        cur=c.execute(
            "INSERT INTO pipeline_runs(status,started_at) VALUES(?,?)",
            ("queued",datetime.now(timezone.utc).isoformat()),
        )
        return cur.lastrowid

def start_pipeline_run(run_id):
    with connect() as c:
        cur=c.execute(
            "UPDATE pipeline_runs SET status='running' WHERE id=? AND status='queued'",
            (run_id,),
        )
        if cur.rowcount != 1:
            raise RuntimeError(f"Pipeline run {run_id} could not be marked running.")

def start_pipeline_module(run_id,module_name):
    with connect() as c:
        c.execute(
            "INSERT INTO pipeline_run_modules(run_id,module_name,status,started_at) VALUES(?,?,?,?)",
            (run_id,module_name,"running",datetime.now(timezone.utc).isoformat()),
        )

def finish_pipeline_module(run_id,module_name,status,detail=None):
    if status not in {"completed","skipped","failed"}:
        raise ValueError(f"Unsupported pipeline module status: {status}")
    with connect() as c:
        cur=c.execute(
            """UPDATE pipeline_run_modules
               SET status=?,completed_at=?,detail=?
               WHERE run_id=? AND module_name=? AND status='running'""",
            (status,datetime.now(timezone.utc).isoformat(),detail,run_id,module_name),
        )
        if cur.rowcount != 1:
            raise RuntimeError(
                f"Pipeline module {module_name} for run {run_id} was not marked running."
            )

def complete_pipeline_run(run_id):
    with connect() as c:
        cur=c.execute(
            """UPDATE pipeline_runs SET status='succeeded',completed_at=?,error=NULL
               WHERE id=? AND status='running'""",
            (datetime.now(timezone.utc).isoformat(),run_id),
        )
        if cur.rowcount != 1:
            raise RuntimeError(f"Pipeline run {run_id} could not be marked succeeded.")

def fail_pipeline_run(run_id,error):
    with connect() as c:
        cur=c.execute(
            """UPDATE pipeline_runs SET status='failed',completed_at=?,error=?
               WHERE id=? AND status IN ('queued','running')""",
            (datetime.now(timezone.utc).isoformat(),error[:2000],run_id),
        )
        if cur.rowcount != 1:
            raise RuntimeError(f"Pipeline run {run_id} could not be marked failed.")

def _pipeline_run_dict(run,c):
    result=dict(run)
    result["run_id"]=result.pop("id")
    result["modules"]=[
        dict(module)
        for module in c.execute(
            """SELECT module_name,status,started_at,completed_at,detail
               FROM pipeline_run_modules WHERE run_id=? ORDER BY id""",
            (result["run_id"],),
        ).fetchall()
    ]
    return result

def get_pipeline_run(run_id):
    with connect() as c:
        run=c.execute("SELECT * FROM pipeline_runs WHERE id=?",(run_id,)).fetchone()
        return _pipeline_run_dict(run,c) if run else None

def list_pipeline_runs(limit=20):
    with connect() as c:
        runs=c.execute(
            "SELECT * FROM pipeline_runs ORDER BY id DESC LIMIT ?",
            (max(1,min(limit,100)),),
        ).fetchall()
        return [_pipeline_run_dict(run,c) for run in runs]

def count_pipeline_runs():
    with connect() as c:
        return c.execute("SELECT COUNT(*) FROM pipeline_runs").fetchone()[0]
