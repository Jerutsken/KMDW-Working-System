import sqlite3
from pathlib import Path
from datetime import datetime, timezone
from .config import settings

def connect():
    settings.sqlite_path.parent.mkdir(parents=True, exist_ok=True)
    c=sqlite3.connect(settings.sqlite_path)
    c.row_factory=sqlite3.Row
    return c

def init_db():
    with connect() as c:
        c.execute("""CREATE TABLE IF NOT EXISTS uploads(
            id INTEGER PRIMARY KEY AUTOINCREMENT, original_name TEXT NOT NULL,
            stored_name TEXT NOT NULL, size_bytes INTEGER NOT NULL,
            extension TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'Staged',
            created_at TEXT NOT NULL)""")

def add_upload(original, stored, size, ext):
    with connect() as c:
        cur=c.execute("INSERT INTO uploads(original_name,stored_name,size_bytes,extension,status,created_at) VALUES(?,?,?,?,?,?)",
            (original,stored,size,ext,"Staged",datetime.now(timezone.utc).isoformat()))
        return cur.lastrowid

def list_uploads(limit=100):
    with connect() as c:
        return [dict(r) for r in c.execute("SELECT * FROM uploads ORDER BY id DESC LIMIT ?",(limit,)).fetchall()]

def count_uploads():
    with connect() as c:
        return c.execute("SELECT COUNT(*) FROM uploads").fetchone()[0]
