# syntax=docker/dockerfile:1.7
# =============================================================================
# Arthala ID — by Robit Al Hazmi
# Multi-stage slim Python 3.12 image for `arthala-worker`
# Production Coolify VPS guardrail: mem_limit=250m (zero ML/pandas/pyarrow deps)
#
# Build from repository root:
#   docker build -f apps/worker/Dockerfile -t arthala-worker:local .
# =============================================================================

FROM ghcr.io/astral-sh/uv:0.14.0 AS uv

# --- Stage 1: Dependency Builder ---------------------------------------------
FROM python:3.12-slim-bookworm AS builder

WORKDIR /app

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

COPY --from=uv /uv /uvx /bin/
COPY pyproject.toml uv.lock .python-version ./

# Install ONLY the ultra-lean `worker` dependency group (aiokafka, psycopg,
# python-telegram-bot, prometheus-client, pydantic, structlog, httpx).
RUN uv sync --frozen --no-dev --only-group worker --no-install-project

# --- Stage 2: Minimal Non-Root Runtime ---------------------------------------
FROM python:3.12-slim-bookworm AS runtime

LABEL org.opencontainers.image.title="arthala-worker" \
      org.opencontainers.image.description="Arthala ID async Kafka alert consumer and @ArthalaIDBot worker" \
      org.opencontainers.image.vendor="Arthala ID by Robit Al Hazmi" \
      org.opencontainers.image.source="https://github.com/robitalhazmi/arthala-id"

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 arthala \
    && useradd --system --uid 10001 --gid arthala --home-dir /app --shell /usr/sbin/nologin arthala

WORKDIR /app

COPY --from=builder --chown=arthala:arthala /app/.venv /app/.venv
COPY --chown=arthala:arthala apps/__init__.py /app/apps/__init__.py
COPY --chown=arthala:arthala apps/worker/__init__.py /app/apps/worker/__init__.py
COPY --chown=arthala:arthala apps/worker/worker /app/apps/worker/worker

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONPATH="/app" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    MALLOC_ARENA_MAX=2 \
    WORKER_METRICS_PORT=9101

USER arthala

EXPOSE 9101

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD ["python", "-c", "import os, sys, urllib.request; port = int(os.getenv('WORKER_METRICS_PORT', '9101')); sys.exit(0) if port <= 0 else urllib.request.urlopen(f'http://127.0.0.1:{port}/metrics', timeout=3)"]

CMD ["python", "-m", "apps.worker.worker.main"]
