# KMDW Working Backend Bundle

This bundle wires the React/Vite frontend to a FastAPI service, supports CSV/JSON/TXT uploads into a persistent staging directory, records activity, checks API health, validates Supabase access tokens, provides read-only warehouse reporting, and includes an ordered PostgreSQL SQL-module runner.

> **Scope note:** The new Supabase project contains unchanged structured source copies in `public`, historical passenger-line/Kafka-JSON sources in `bronze`, and adapted Silver/Gold schemas and reporting views. The SQL modules read the restored Bronze sources for passengers and Kafka while preserving the original public tables; new live Kafka payload bytes go to a separate Bronze table. A restricted `kmdw_dashboard_reader` role and `SUPABASE_READONLY_DB_URL` are configured for dashboard reporting.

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

Local uploads are saved to the named Docker volume `kmdw-data:/app/data/stage`; upload activity is persisted in SQLite in that volume. Uploaded files remain in staging and are not loaded into Bronze. Kafka uses its separate optional ingestion flow described below.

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
| GET | `/api/v1/pipeline/runs` | Recent durable pipeline runs and module outcomes (`?limit=1-100`) | Authenticated when enabled |
| GET | `/api/v1/pipeline/runs/{run_id}` | One pipeline run with per-module outcomes | Authenticated when enabled |
| POST | `/api/v1/pipeline/run` | Transactional module execution; returns its persisted run record | Operator |

## SQL runner integration

See `backend/sql/README.md`. Add the team's original, reviewed SQL files using the ordered names documented there. Each module is run in its own PostgreSQL transaction. The runner uses a direct Postgres connection because DDL and non-public schemas are not generally suitable for PostgREST RPC. The optional Kafka module may be omitted. The run is serialized in-process; for multi-replica deployments add a PostgreSQL advisory lock or a durable job queue before allowing concurrent execution.

Pipeline run and per-module statuses are stored in the backend SQLite database configured by `ACTIVITY_DB`, alongside upload activity. The dashboard lists recent run outcomes; detailed module statuses are expandable. Keep the SQLite database on persistent storage (the Docker Compose `kmdw-data` volume does this). Failed run history stores the failing module and exception type, not raw database error details; full diagnostic exceptions are written to backend logs.

## Kafka ingestion (local development)

The historical passenger export is preserved in `bronze.passenger_raw_lines` (`lineno`, the exact original `line`, and parsed fields); the historical Kafka export is preserved in `bronze.kafka_raw_history` (`msg` as its original JSON text plus parsed fields). The existing structured `public` tables remain unchanged as comparison copies. New Kafka records are stored append-only in `bronze.kafka_messages`, retaining raw bytes and topic/partition/offset. The passenger and Kafka SQL modules read the restored Bronze sources when rebuilding Silver and Gold. The migrations in `backend/sql/migrations` add these tables and the unified Kafka source view without moving or rewriting public rows.

The supplied historical exports have been imported: 2,831 passenger lines and 970 Kafka messages. Read-only comparisons confirmed the parsed rows match the existing public copies, and the historical `line`/`msg` values are preserved exactly. The new live-message table is still empty until a Kafka producer sends events.

The optional Docker Compose profile runs a local Redpanda broker, creates the `flight-status-events` topic, and starts a continuous consumer:

```bash
docker compose --profile kafka up --build
```

In another terminal, publish one synthetic event to verify the local flow:

```bash
docker compose --profile kafka exec kafka-worker python -m app.kafka_producer
```

The expected JSON fields are `event_id`, `flight_id`, `flight_date` (`YYYY-MM-DD`), `status`, `delay_minutes`, and `update_time` (ISO 8601). The consumer stores the original Kafka bytes and Kafka topic/partition/offset, then commits the offset only after the database transaction succeeds. Replayed offsets are safe because the database key is `(topic, partition_id, offset_id)`. Malformed JSON is retained with its raw bytes and null parsed fields for later rejection/audit.

To repeat this one-time import in a fresh project, first apply the Bronze migrations, then from the `backend` directory run:

```powershell
python -m app.import_historical_sources `
  "C:\path\to\passengers_raw_rows.csv" `
  "C:\path\to\kafka_raw_rows.csv"
```

The importer reads the workspace `.env`, verifies its Supabase project identity, and refuses to overwrite non-empty history tables. It prints row counts only, not passenger or message contents. The current project has already been imported, so rerunning it there will stop safely.

By default the worker uses `SUPABASE_DB_URL` for local development; set `KAFKA_DATABASE_URL` to a dedicated writer role before deployment. Never use a database URL in browser code. The worker continuously ingests to Bronze, but Silver/Gold are still rebuilt by the existing pipeline endpoint; Kafka ingestion does not automatically run the full warehouse pipeline. A real feed still requires an upstream producer and a broker/topic, which have not been provided. Running the sample producer will add one synthetic event to the configured Supabase project when the worker consumes it.

## Production hardening checklist

- Set `AUTH_REQUIRED=true`; configure Supabase sign-in and implement access-token refresh.
- Use a separate TLS-enabled, read-only database role for warehouse reporting and a controlled privileged credential for approved pipeline operations; do not use service-role keys or database URLs in browser code.
- Restrict CORS to the deployed frontend origin.
- Add malware/content scanning and upload quotas; move staging to private object storage for multi-instance deployment.
- Add cross-process locking, structured logs, metrics, and backups. Pipeline run records are persisted locally in SQLite; for multiple backend replicas, move run tracking to shared durable storage or a job queue.
- For Kafka deployment, replace local Redpanda with the approved managed broker, configure TLS/SASL secrets, and use a least-privilege writer role for `bronze.kafka_messages`.
- Review SQL scripts for destructive DDL and confirm idempotency/rollback semantics in a non-production project.
- Configure secrets in deployment platform, never commit `.env`.

## CI/CD outline

1. Pull request: Python compile/lint + API tests; `npm ci && npm run build`; dependency and secret scanning.
2. Build and tag immutable backend/frontend images.
3. Deploy to staging with required environment secrets; smoke-test `/health`, upload, auth rejection, and pipeline-module preflight.
4. Promote to production only after SQL validation and approval; use rollback to previous image tag.
