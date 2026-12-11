from pydantic import BaseModel
import os
from pathlib import Path

class Settings(BaseModel):
    app_name: str = os.getenv("APP_NAME", "KMDW Backend")
    supabase_url: str = os.getenv("SUPABASE_URL", "").rstrip("/")
    supabase_anon_key: str = os.getenv("SUPABASE_ANON_KEY", "")
    database_url: str = os.getenv("SUPABASE_DB_URL", "")
    warehouse_readonly_database_url: str = os.getenv("SUPABASE_READONLY_DB_URL", "")
    auth_required: bool = os.getenv("AUTH_REQUIRED", "false").lower() == "true"
    allowed_origins: list[str] = [x.strip() for x in os.getenv("CORS_ORIGINS", "http://localhost:5173").split(",") if x.strip()]
    upload_dir: Path = Path(os.getenv("UPLOAD_DIR", "/app/data/stage"))
    max_upload_mb: int = int(os.getenv("MAX_UPLOAD_MB", "100"))
    sql_dir: Path = Path(os.getenv("SQL_MODULE_DIR", "/app/sql"))
    sqlite_path: Path = Path(os.getenv("ACTIVITY_DB", "/app/data/activity.sqlite3"))

settings = Settings()
