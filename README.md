# KMDW Working Backend Bundle

This bundle wires the React/Vite frontend to a FastAPI service, supports CSV/JSON/TXT uploads into a persistent staging directory, records activity, checks API health, validates Supabase access tokens, provides read-only warehouse reporting, and includes an ordered PostgreSQL SQL-module runner.

> **Scope note:** The new Supabase project now contains the imported public source tables plus the adapted Silver/Gold schemas and reporting views. Ordered, version-controlled transformation modules are in `backend/sql`; they preserve the imported `public` tables and write to `stg`, `dw`, and `mart`. The passenger and Kafka sources were imported in structured form, so their original line/JSON serialization is not preserved. A restricted `kmdw_dashboard_reader` role and `SUPABASE_READONLY_DB_URL` are configured for dashboard reporting.

## Run locally (Docker)

```bash
cp .env.example .env
# Fill SUPABASE_URL, SUPABASE_ANON_KEY, SUPABASE_DB_URL, and SUPABASE_READONLY_DB_URL.
# Keep AUTH_REQUIRED=false only for local development.
docker compose up --build
```

Frontend: http://localhost:5173  
API docs: http://localhost:8000/docs  
Health: http://localhost:8000/health

Local uploads are saved to the named Docker volume `kmdw-data:/app/data/stage`; upload activity is persisted in SQLite in that volume. This is a staging service, not yet a bronze loader: mapping uploads into bronze tables requires the group's DDL and ingestion rules.

## Run without Docker

```bash
cd backend
python -m venv .venv
# Windows: .venv\Scripts\activate ; macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
# Set env vars from ../.env (or export them in your shell); point UPLOAD_DIR, SQL_MODULE_DIR and ACTIVITY_DB to local paths.
uvicorn app.main:app --reload --port 8000
```

In another terminal:

```bash
cd frontend
npm install
# Windows PowerShell: $env:VITE_API_URL='http://localhost:8000'
# macOS/Linux: export VITE_API_URL=http://localhost:8000
npm run dev
```

## Supabase Auth and warehouse access

Set `AUTH_REQUIRED=true` outside local development. The backend validates the incoming bearer token by calling Supabase Auth `/auth/v1/user` using the configured project URL and anon key. The frontend provides a basic email/password sign-in form and sends its access token as `Authorization: Bearer <token>`. Production still needs session refresh. Operator endpoints require `app_metadata.role` to be one of `admin`, `operator`, or `data_engineer`; user-editable `user_metadata` is not trusted. Local default auth bypass is strictly for development and must not be deployed.

The [manual reporting setup script](./docs/supabase-reporting-setup.sql) has been applied to the connected Supabase project. It creates four aggregate views and a separate `kmdw_dashboard_reader` login role. That role receives `CONNECT` on `postgres`, `USAGE` on `mart`, and `SELECT` on the four API views, with no direct access to `stg` or `dw`. The aggregate quality view is owned by the database owner, so it can count the RLS-protected audit tables without exposing their raw rows. The role and API use read-only transactions. The setup is not run by the application and changed database objects and permissions only; it did not modify warehouse rows. Do not reuse the pipeline's privileged `SUPABASE_DB_URL`, and never put a database URL or service-role key in the frontend.

The summary reports source-table count, sales/revenue, flight-status counts, silver rejects/quality-log totals, and the official same-day revenue-by-status view. Interpret the supplied data carefully: the documented passenger-ID mapping is unconfirmed, and the current data has no same-day status matches for agency sales.

See [the Supabase validation report](./docs/supabase-validation.md) for the baseline schema inventory, current reporting-role verification, grants, RLS status, and open business decisions. The initial inventory used read-only queries; the later reporting setup applied DDL and grants only, not warehouse row changes.

## API

| Method | Route | Purpose | Access |
|---|---|---|---|
| GET | `/health` | API/config status | Public |
| GET | `/api/v1/dashboard` | Upload count, stage labels | Authenticated when enabled |
| GET | `/api/v1/warehouse/summary` | Read-only Silver/Gold metrics for the dashboard | Authenticated when enabled |
| GET | `/api/v1/files` | Upload activity | Authenticated when enabled |
| POST | `/api/v1/files` | Multipart CSV/JSON/TXT upload to stage | Operator |
| GET | `/api/v1/pipeline/modules` | Ordered SQL-module availability | Authenticated when enabled |
| POST | `/api/v1/pipeline/run` | Transactional module execution | Operator |

## SQL runner integration

See `backend/sql/README.md`. Add the team's original, reviewed SQL files using the ordered names documented there. Each module is run in its own PostgreSQL transaction. The runner uses a direct Postgres connection because DDL and non-public schemas are not generally suitable for PostgREST RPC. The optional Kafka module may be omitted. The run is serialized in-process; for multi-replica deployments add a PostgreSQL advisory lock or a durable job queue before allowing concurrent execution.

## Production hardening checklist

- Set `AUTH_REQUIRED=true`; configure Supabase sign-in and implement access-token refresh.
- Use a separate TLS-enabled, read-only database role for warehouse reporting and a controlled privileged credential for approved pipeline operations; do not use service-role keys or database URLs in browser code.
- Restrict CORS to the deployed frontend origin.
- Add malware/content scanning and upload quotas; move staging to private object storage for multi-instance deployment.
- Add durable pipeline run records, cross-process locking, structured logs, metrics, and backups.
- Review SQL scripts for destructive DDL and confirm idempotency/rollback semantics in a non-production project.
- Configure secrets in deployment platform, never commit `.env`.

## CI/CD outline

1. Pull request: Python compile/lint + API tests; `npm ci && npm run build`; dependency and secret scanning.
2. Build and tag immutable backend/frontend images.
3. Deploy to staging with required environment secrets; smoke-test `/health`, upload, auth rejection, and pipeline-module preflight.
4. Promote to production only after SQL validation and approval; use rollback to previous image tag.
