from pydantic import BaseModel
import os
from pathlib import Path

DEFAULT_SQL_DIR = Path(__file__).resolve().parents[1] / "sql"
CONFIGURED_SQL_DIR = os.getenv("SQL_MODULE_DIR", str(DEFAULT_SQL_DIR))
SQL_DIR = Path(CONFIGURED_SQL_DIR)
if CONFIGURED_SQL_DIR.replace("\\", "/") == "/app/sql" and not SQL_DIR.is_dir():
    SQL_DIR = DEFAULT_SQL_DIR

class Settings(BaseModel):
    app_name: str = os.getenv("APP_NAME", "KMDW Backend")
    supabase_url: str = os.getenv("SUPABASE_URL", "").rstrip("/")
    supabase_anon_key: str = os.getenv("SUPABASE_ANON_KEY", "")
    database_url: str = os.getenv("SUPABASE_DB_URL", "")
    warehouse_readonly_database_url: str = os.getenv("SUPABASE_READONLY_DB_URL", "")
    kafka_database_url: str = os.getenv("KAFKA_DATABASE_URL") or os.getenv("SUPABASE_DB_URL", "")
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    kafka_topic: str = os.getenv("KAFKA_TOPIC", "flight-status-events")
    kafka_consumer_group: str = os.getenv("KAFKA_CONSUMER_GROUP", "kmdw-flight-status-ingestor")
    kafka_auto_offset_reset: str = os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest")
    auth_required: bool = os.getenv("AUTH_REQUIRED", "false").lower() == "true"
    allowed_origins: list[str] = [x.strip() for x in os.getenv("CORS_ORIGINS", "http://localhost:5173").split(",") if x.strip()]
    upload_dir: Path = Path(os.getenv("UPLOAD_DIR", "/app/data/stage"))
    max_upload_mb: int = int(os.getenv("MAX_UPLOAD_MB", "100"))
    sql_dir: Path = SQL_DIR
    sqlite_path: Path = Path(os.getenv("ACTIVITY_DB", "/app/data/activity.sqlite3"))

settings = Settings()
