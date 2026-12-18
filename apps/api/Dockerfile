# syntax=docker/dockerfile:1.7
# =============================================================================
# Arthala ID — by Robit Al Hazmi
# Multi-stage slim Python 3.12 image for `arthala-api`
# Production Coolify VPS guardrail: mem_limit=450m, Uvicorn --workers 1
#
# Build from repository root:
#   docker build -f apps/api/Dockerfile -t arthala-api:local .
# =============================================================================

FROM ghcr.io/astral-sh/uv:0.13.0 AS uv

# --- Stage 1: Dependency Builder ---------------------------------------------
FROM python:3.12-slim-bookworm AS builder

WORKDIR /app

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

COPY --from=uv /uv /uvx /bin/
COPY pyproject.toml uv.lock .python-version ./

# Install ONLY the isolated `api` dependency group (excludes mlflow, evidently,
# duckdb, dbt, playwright, pytest, ruff, mypy to keep image + RSS under 450m).
RUN uv sync --frozen --no-dev --only-group api --no-install-project

# --- Stage 2: Minimal Non-Root Runtime ---------------------------------------
FROM python:3.12-slim-bookworm AS runtime

LABEL org.opencontainers.image.title="arthala-api" \
      org.opencontainers.image.description="Arthala ID FastAPI REST & LightGBM+SHAP inference service" \
      org.opencontainers.image.vendor="Arthala ID by Robit Al Hazmi" \
      org.opencontainers.image.source="https://github.com/robitalhazmi/arthala-id"

# libgomp1 is required at runtime by LightGBM's native OpenMP shared library.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libgomp1 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 arthala \
    && useradd --system --uid 10001 --gid arthala --home-dir /app --shell /usr/sbin/nologin arthala

WORKDIR /app

COPY --from=builder --chown=arthala:arthala /app/.venv /app/.venv
COPY --chown=arthala:arthala apps/__init__.py /app/apps/__init__.py
COPY --chown=arthala:arthala apps/api/__init__.py /app/apps/api/__init__.py
COPY --chown=arthala:arthala apps/api/app /app/apps/api/app

# Memory hygiene for 1 vCPU / 450 MiB Coolify container cap:
# - MALLOC_ARENA_MAX=2 prevents glibc per-thread arena RSS bloat
# - Single-threaded OpenMP/BLAS avoids thread-pool overhead on 1 vCPU
ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONPATH="/app" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    MALLOC_ARENA_MAX=2 \
    OMP_NUM_THREADS=1 \
    OPENBLAS_NUM_THREADS=1 \
    PORT=8000

USER arthala

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=25s --retries=3 \
    CMD ["python", "-c", "import os, urllib.request; port = os.getenv('PORT', '8000'); urllib.request.urlopen(f'http://127.0.0.1:{port}/health', timeout=3)"]

# Strictly 1 Uvicorn worker so the LightGBM + SHAP bundle is loaded once in RAM.
CMD ["uvicorn", "apps.api.app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1", "--proxy-headers", "--forwarded-allow-ips", "*"]
