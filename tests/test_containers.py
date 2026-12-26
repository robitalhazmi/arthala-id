"""Container build, security & 2 GB Coolify VPS guardrail tests (Task 3.5)."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
API_DOCKERFILE = REPO_ROOT / "apps" / "api" / "Dockerfile"
WORKER_DOCKERFILE = REPO_ROOT / "apps" / "worker" / "Dockerfile"
DOCKERIGNORE = REPO_ROOT / ".dockerignore"
COOLIFY_COMPOSE = REPO_ROOT / "infra" / "coolify" / "docker-compose.prod.yml"
ALLOY_DOCKERFILE = REPO_ROOT / "infra" / "coolify" / "alloy" / "Dockerfile"
ALLOY_CONFIG = REPO_ROOT / "infra" / "coolify" / "alloy" / "config.alloy"
VERIFY_PROD_SCRIPT = REPO_ROOT / "infra" / "coolify" / "verify-prod.sh"


def _read_text(path: Path) -> str:
    assert path.exists(), f"Expected container file missing: {path}"
    return path.read_text(encoding="utf-8")


def _parse_from_stages(dockerfile_text: str) -> list[str]:
    return re.findall(r"^\s*FROM\s+(.+)$", dockerfile_text, flags=re.MULTILINE)


def test_dockerignore_excludes_secrets_caches_and_heavy_directories() -> None:
    """Ensure local secrets, caches, frontend, and pipeline artifacts never enter image builds."""
    raw = _read_text(DOCKERIGNORE)
    lines = {line.strip() for line in raw.splitlines() if line.strip() and not line.startswith("#")}

    required_exclusions = {
        ".git",
        ".env",
        ".env.*",
        "*.pem",
        "*.key",
        "kafka-ssl/",
        ".venv/",
        "apps/web/",
        "node_modules/",
        "pipelines/",
        "tests/",
        "*.parquet",
        "*.duckdb",
    }
    missing = required_exclusions - lines
    assert not missing, f"Missing required .dockerignore entries: {sorted(missing)}"


def test_api_dockerfile_multistage_slim_non_root_and_single_worker() -> None:
    """Verify `apps/api/Dockerfile` honors slim Python 3.12, isolated `api` group, and 450m cap."""
    text = _read_text(API_DOCKERFILE)
    stages = _parse_from_stages(text)

    # Multi-stage build: uv binary stage + builder + runtime
    assert len(stages) >= 3
    assert any("ghcr.io/astral-sh/uv:" in stage for stage in stages)
    python_slim_stages = [s for s in stages if "python:3.12-slim" in s]
    assert len(python_slim_stages) == 2

    # Frozen, isolated `api` dependency group only (no dev/mlflow/evidently/duckdb/playwright)
    assert "uv sync --frozen --no-dev --only-group api" in text
    assert "--group ml" not in text
    assert "--group pipelines" not in text

    # Native LightGBM runtime dependency + non-root user + healthcheck
    assert "libgomp1" in text
    assert "USER arthala" in text
    assert "HEALTHCHECK" in text
    assert "/health" in text

    # Memory hygiene & strict single-worker Uvicorn cap (AGENTS.md §2.1)
    assert "MALLOC_ARENA_MAX=2" in text
    assert "OMP_NUM_THREADS=1" in text
    assert '"--workers", "1"' in text
    assert '"apps.api.app.main:app"' in text

    # Strict runtime source isolation (never bundle worker or batch pipelines into API image)
    assert "apps/api/app" in text
    assert "apps/worker" not in text
    assert "COPY pipelines" not in text


def test_worker_dockerfile_multistage_slim_non_root_and_lean_deps() -> None:
    """Verify `apps/worker/Dockerfile` honors slim Python 3.12, isolated `worker` group & 250m."""
    text = _read_text(WORKER_DOCKERFILE)
    stages = _parse_from_stages(text)

    assert len(stages) >= 3
    assert any("ghcr.io/astral-sh/uv:" in stage for stage in stages)
    python_slim_stages = [s for s in stages if "python:3.12-slim" in s]
    assert len(python_slim_stages) == 2

    # Ultra-lean `worker` group only (zero pandas/numpy/lightgbm/shap/fastapi)
    assert "uv sync --frozen --no-dev --only-group worker" in text
    assert "--group api" not in text
    assert "--group ml" not in text
    assert "--group pipelines" not in text
    assert "libgomp1" not in text

    # Non-root user, memory hygiene, Prometheus metrics healthcheck, and entrypoint
    assert "USER arthala" in text
    assert "MALLOC_ARENA_MAX=2" in text
    assert "EXPOSE 9101" in text
    assert "HEALTHCHECK" in text
    assert "/metrics" in text
    assert '"apps.worker.worker.main"' in text

    # Strict runtime source isolation
    assert "apps/worker/worker" in text
    assert "apps/api" not in text
    assert "COPY pipelines" not in text


def test_coolify_prod_compose_enforces_2gb_vps_guardrails_and_traefik() -> None:
    """Verify `infra/coolify/docker-compose.prod.yml` matches Task 5.1 & AGENTS.md §2.1."""
    raw = _read_text(COOLIFY_COMPOSE)
    parsed: dict[str, Any] = yaml.safe_load(raw)
    services = parsed["services"]

    assert set(services.keys()) == {"arthala-api", "arthala-worker", "grafana-alloy"}

    api = services["arthala-api"]
    assert api["mem_limit"] == "450m"
    assert api["build"]["context"] == "."
    assert api["build"]["dockerfile"] == "apps/api/Dockerfile"
    assert "--workers" in api["command"] and "1" in api["command"]
    assert "8000" in [str(p) for p in api["expose"]]
    assert "ports" not in api
    assert "SERVICE_FQDN_ARTHALA_API_8000" in api["environment"]
    assert "https://arthala.robitalhazmi.com" in api["environment"]["API_CORS_ORIGINS"]
    assert "https://arthala-id.robitalhazmi.workers.dev" in api["environment"]["API_CORS_ORIGINS"]
    assert "healthcheck" in api
    assert "no-new-privileges:true" in api["security_opt"]

    worker = services["arthala-worker"]
    assert worker["mem_limit"] == "250m"
    assert worker["build"]["context"] == "."
    assert worker["build"]["dockerfile"] == "apps/worker/Dockerfile"
    assert "9101" in [str(p) for p in worker["expose"]]
    assert "ports" not in worker
    assert "healthcheck" in worker
    assert "no-new-privileges:true" in worker["security_opt"]

    alloy = services["grafana-alloy"]
    assert alloy["mem_limit"] == "100m"
    assert alloy["build"]["context"] == "./infra/coolify/alloy"
    assert alloy["build"]["dockerfile"] == "Dockerfile"
    assert "volumes" not in alloy
    assert alloy["environment"]["GOMEMLIMIT"] == "75MiB"
    assert "healthcheck" in alloy
    assert "no-new-privileges:true" in alloy["security_opt"]

    # Coolify executes Compose from Base Directory (/): never escape repo root via `..`.
    for svc_name, svc_cfg in services.items():
        build_ctx = str(svc_cfg.get("build", {}).get("context", ""))
        assert not build_ctx.startswith(".."), f"{svc_name} escapes repo root: {build_ctx}"


def test_alloy_config_and_verify_prod_script_are_wired_cleanly() -> None:
    """Verify Alloy bakes config.alloy cleanly and verify-prod enforces < 1.1 GB."""
    alloy_dockerfile = _read_text(ALLOY_DOCKERFILE)
    assert "FROM grafana/alloy:v" in alloy_dockerfile
    assert "COPY config.alloy /etc/alloy/config.alloy" in alloy_dockerfile

    alloy_text = _read_text(ALLOY_CONFIG)
    assert "arthala-api:8000" in alloy_text
    assert "arthala-worker:9101" in alloy_text
    assert 'sys.env("GRAFANA_PROM_REMOTE_WRITE_URL")' in alloy_text
    assert 'sys.env("GRAFANA_PROM_USERNAME")' in alloy_text
    assert 'sys.env("GRAFANA_CLOUD_API_TOKEN")' in alloy_text

    verify_text = _read_text(VERIFY_PROD_SCRIPT)
    assert "MAX_VPS_USED_MIB" in verify_text
    assert "1126" in verify_text
    assert "https://arthala.robitalhazmi.com" in verify_text
    assert "/health" in verify_text
    assert "/v1/screener" in verify_text
    assert "/v1/status" in verify_text
