# Arthala ID — by Robit Al Hazmi
# Standardized local dev & quality commands. Run `just` to list recipes.

set dotenv-load
set shell := ["bash", "-euo", "pipefail", "-c"]

compose_local := "docker compose -f infra/docker/docker-compose.local.yml"
compose_prod := "infra/coolify/docker-compose.prod.yml"
pg_user := env_var_or_default("POSTGRES_USER", "arthala")
pg_db := env_var_or_default("POSTGRES_DB", "arthala")

# List available recipes
default:
    @just --list --unsorted

# --- Setup -------------------------------------------------------------------

# Install Python deps (frozen lockfile) and git hooks
[group('setup')]
bootstrap:
    uv sync --frozen
    uv run pre-commit install
    @test -f .env || (cp .env.example .env && echo "Created .env from .env.example (local defaults)")

# --- Local sandbox (Postgres 16 + MinIO + Redpanda) --------------------------

# Start the offline local sandbox, then run the idempotent bucket/topic init jobs
[group('sandbox')]
up:
    {{ compose_local }} up -d --wait postgres minio redpanda redpanda-console
    {{ compose_local }} run --rm minio-init
    {{ compose_local }} run --rm redpanda-init

# Stop the local sandbox (keeps volumes)
[group('sandbox')]
down:
    {{ compose_local }} down

# Stop the local sandbox AND delete its volumes (local data only)
[group('sandbox')]
nuke:
    {{ compose_local }} down -v

# Show sandbox container status
[group('sandbox')]
ps:
    {{ compose_local }} ps

# Tail sandbox logs (optionally for one service)
[group('sandbox')]
logs service="":
    {{ compose_local }} logs -f --tail=100 {{ service }}

# Re-apply the idempotent DDL to LOCAL Postgres (no host psql required)
[group('sandbox')]
db-init:
    {{ compose_local }} exec -T postgres psql -v ON_ERROR_STOP=1 -U {{ pg_user }} -d {{ pg_db }} < infra/sql/ddl.sql

# Verify local sandbox or production free cloud services (Task 0.4) and apply DDL via Python psycopg
[group('sandbox')]
cloud-check env="local":
    uv run python -m pipelines.ingestion.cloud_bootstrap --env {{ env }} --ensure-bucket

# Audit Coolify 1 vCPU / 2 GB VPS memory caps, swap, and dashboard health (Task 0.5 / 5.1)
[group('quality')]
vps-audit:
    uv run python -m pipelines.ingestion.vps_audit --compose-file infra/coolify/docker-compose.prod.yml

# Verify deployed Coolify HTTPS API endpoints, CORS, and concurrent load (Task 5.1)
[group('quality')]
prod-verify api_url:
    bash infra/coolify/verify-prod.sh {{ api_url }}

# Open a psql shell on LOCAL Postgres
[group('sandbox')]
psql:
    {{ compose_local }} exec postgres psql -U {{ pg_user }} -d {{ pg_db }}

# --- Quality gates -----------------------------------------------------------

# Ruff lint
[group('quality')]
lint:
    uv run ruff check .

# Auto-fix lint issues and format code
[group('quality')]
fmt:
    uv run ruff check --fix .
    uv run ruff format .

# Strict mypy type check
[group('quality')]
typecheck:
    uv run mypy apps/api apps/worker pipelines

# Pytest with coverage
[group('quality')]
test *args:
    uv run pytest --cov {{ args }}

# Validate dbt-duckdb parse, Silver/Gold models, and schema tests
[group('quality')]
dbt-check:
    cd pipelines/dbt && uv run dbt parse --target local && uv run dbt run --target local && uv run dbt test --target local

# Validate docker compose files
[group('quality')]
compose-check:
    {{ compose_local }} config -q
    @if [ -f {{ compose_prod }} ]; then docker compose --project-directory . -f {{ compose_prod }} config -q; fi

# Build multi-stage slim Python 3.12 production images locally (Task 3.5)
[group('quality')]
docker-build:
    docker build -f apps/api/Dockerfile -t arthala-api:local .
    docker build -f apps/worker/Dockerfile -t arthala-worker:local .

# Validate Next.js frontend (lint, strict typecheck, unit tests, Next.js + Cloudflare Workers vinext builds)
[group('quality')]
web-check:
    cd apps/web && npm run lint && npm run typecheck && npm test && npm run build && npm run build:vinext

# Deploy apps/web to Cloudflare Workers Free Tier (requires `npx cf auth login` or CLOUDFLARE_API_TOKEN)
[group('services')]
web-deploy:
    cd apps/web && npm run deploy:vinext

# Run every Python + dbt + compose gate enforced by CI
[group('quality')]
check:
    uv run ruff check .
    uv run ruff format --check .
    uv run mypy apps/api apps/worker pipelines
    uv run pytest --cov
    @just dbt-check
    @just compose-check

# Run all pre-commit hooks against the whole repo
[group('quality')]
pre-commit:
    uv run pre-commit run --all-files

# --- Pipelines & services (implemented in later phases) -----------------------

# Bronze -> Silver -> Gold -> local Postgres (Phase 1)
[group('pipelines')]
etl-local:
    uv run python -m pipelines.ingestion.runner --env local
    cd pipelines/dbt && uv run dbt run --target local && uv run dbt test --target local
    uv run python -m pipelines.ingestion.sync_neon --env local

# Train LightGBM distress model locally (Phase 2)
[group('pipelines')]
ml-train:
    uv run python -m pipelines.ml.train --env local

# Evaluate MLflow @staging vs @production PR-AUC gate locally (Phase 2)
[group('pipelines')]
ml-promote:
    uv run python -m pipelines.ml.promote --env local

# Run daily batch LightGBM + bilingual SHAP scoring locally (Phase 2)
[group('pipelines')]
ml-score:
    uv run python -m pipelines.ml.score --env local --source auto --model-source auto

# Train & promote v1.5 LightGBM dividend sustainability model locally (Task 6.1)
[group('pipelines')]
ml-dividend-train:
    uv run python -m pipelines.ml.dividend_safety --action train --env local --source auto

# Batch-score v1.5 dividend cut risk into local Postgres fct_dividend_calendar (Task 6.1)
[group('pipelines')]
ml-dividend-score:
    uv run python -m pipelines.ml.dividend_safety --action score --env local --source auto --model-source auto

# Evidently drift check locally (Phase 2)
[group('pipelines')]
ml-monitor:
    uv run python -m pipelines.ml.monitor --env local

# Replay historical IDX ticks into local Redpanda (Phase 3)
[group('pipelines')]
replay speed="10" tickers="BBCA,BBRI,ASII,TLKM":
    uv run python -m pipelines.replay.producer --speed {{ speed }} --tickers {{ tickers }}

# FastAPI dev server (Phase 3)
[group('services')]
api:
    uv run uvicorn apps.api.app.main:app --reload --port 8000

# Kafka consumer + @ArthalaIDBot (Phase 3)
[group('services')]
worker:
    uv run python -m apps.worker.worker.main

# Next.js dev server (Phase 4)
[group('services')]
web:
    cd apps/web && npm run dev
