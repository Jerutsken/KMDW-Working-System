import logging

from fastapi import FastAPI, UploadFile, File, Depends, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pathlib import Path
import uuid
from .config import settings
from .storage import (
    add_upload,
    count_pipeline_runs,
    count_staged_uploads,
    count_uploads,
    get_pipeline_run,
    init_db,
    list_pipeline_runs,
    list_uploads,
)
from .auth import current_user, require_operator
from .pipeline import PipelineRunFailure, catalog, run_pipeline
from .warehouse import (
    WarehouseNotConfigured,
    WarehouseUnavailable,
    get_warehouse_summary,
)

logger = logging.getLogger(__name__)
app=FastAPI(title=settings.app_name,version="0.1.0",description="KMDW ingestion and SQL pipeline API")
app.add_middleware(CORSMiddleware,allow_origins=settings.allowed_origins,allow_credentials=True,allow_methods=["GET","POST","OPTIONS"],allow_headers=["Authorization","Content-Type","apikey"])
@app.on_event("startup")
def startup():
    settings.upload_dir.mkdir(parents=True,exist_ok=True);init_db()

@app.get("/health")
def health():
    return {
        "status":"ok",
        "service":"kmdw-api",
        "supabase_configured":bool(settings.supabase_url and settings.database_url),
        "warehouse_readonly_configured":bool(settings.supabase_url and settings.warehouse_readonly_database_url),
        "auth_required":settings.auth_required,
    }

@app.get("/api/v1/dashboard",dependencies=[Depends(current_user)])
def dashboard():
    return {"uploaded_files":count_uploads(),"datasets":None,"pipeline_stages":["Stage","Bronze","Silver","Gold"],"datasets_note":"Dataset count is intentionally not inferred; connect the documented mart catalog query."}


@app.get("/api/v1/warehouse/summary",dependencies=[Depends(current_user)])
async def warehouse_summary():
    try:
        return await get_warehouse_summary()
    except WarehouseNotConfigured as exc:
        raise HTTPException(status_code=503,detail=str(exc)) from exc
    except WarehouseUnavailable as exc:
        logger.exception("Could not load the warehouse summary")
        raise HTTPException(
            status_code=503,
            detail="Warehouse data is unavailable; check the read-only database connection and schema grants.",
        ) from exc


@app.get("/api/v1/files",dependencies=[Depends(current_user)])
def files(limit:int=100):
    return {
        "items": list_uploads(max(1, min(limit, 500))),
        "total": count_uploads(),
        "staged": count_staged_uploads(),
    }

@app.post("/api/v1/files",dependencies=[Depends(require_operator)])
async def upload_file(file:UploadFile=File(...)):
    original=Path(file.filename or "upload").name
    ext=Path(original).suffix.lower()
    if ext not in {".csv",".json",".txt"}:
        raise HTTPException(415,"Only CSV, JSON, and TXT files are accepted")
    max_bytes=settings.max_upload_mb*1024*1024
    stored=f"{uuid.uuid4().hex}{ext}"
    target=settings.upload_dir/stored
    size=0
    try:
        with target.open("wb") as out:
            while chunk:=await file.read(1024*1024):
                size+=len(chunk)
                if size>max_bytes: raise HTTPException(413,f"File exceeds {settings.max_upload_mb} MB limit")
                out.write(chunk)
    except Exception:
        target.unlink(missing_ok=True);raise
    row_id=add_upload(original,stored,size,ext)
    return {"id":row_id,"name":original,"stored_name":stored,"size_bytes":size,"stage":"Stage","status":"Staged"}

@app.get("/api/v1/pipeline/modules",dependencies=[Depends(current_user)])
def modules():
    return {"modules":catalog(),"ready":all(x["available"] for x in catalog() if x["name"]!="07_kafka_optional")}

@app.get("/api/v1/pipeline/runs",dependencies=[Depends(current_user)])
def pipeline_runs(limit:int=20):
    safe_limit=max(1,min(limit,100))
    return {"items":list_pipeline_runs(safe_limit),"total":count_pipeline_runs()}

@app.get("/api/v1/pipeline/runs/{run_id}",dependencies=[Depends(current_user)])
def pipeline_run_detail(run_id:int):
    result=get_pipeline_run(run_id)
    if result is None:
        raise HTTPException(404,"Pipeline run not found")
    return result

@app.post("/api/v1/pipeline/run",dependencies=[Depends(require_operator)])
async def pipeline_run():
    try:
        return await run_pipeline()
    except PipelineRunFailure as exc:
        raise HTTPException(
            status_code=exc.status_code,
            detail={"run_id":exc.run_id,"message":str(exc)},
        ) from exc
