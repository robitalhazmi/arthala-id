"""Health readiness probe endpoint (``GET /health``)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Literal

from fastapi import APIRouter, Request, status
from fastapi.responses import JSONResponse

from apps.api.app.core.config import ApiSettings
from apps.api.app.core.db import ApiRepositoryProtocol
from apps.api.app.ml.model_loader import DistressInferenceService
from apps.api.app.schemas.api import HealthResponse

router = APIRouter(tags=["health"])


@router.get("/health", response_model=HealthResponse)
async def get_health(request: Request) -> JSONResponse:
    """Report service liveness, Neon Postgres reachability, and loaded ML model metadata."""
    settings: ApiSettings = request.app.state.settings
    repo: ApiRepositoryProtocol = request.app.state.repo
    inference: DistressInferenceService = request.app.state.inference

    db_ok = await repo.ping()
    health_status: Literal["ok", "degraded"] = "ok" if db_ok else "degraded"
    db_state: Literal["ok", "unavailable"] = "ok" if db_ok else "unavailable"

    payload = HealthResponse(
        status=health_status,
        version=settings.api_version,
        database=db_state,
        ml_model_loaded=inference.is_ml_model_loaded,
        active_model_version=inference.model_version,
        model_source=inference.model_source,
        timestamp_utc=datetime.now(tz=UTC),
    )
    http_code = status.HTTP_200_OK if db_ok else status.HTTP_503_SERVICE_UNAVAILABLE
    return JSONResponse(status_code=http_code, content=payload.model_dump(mode="json"))
