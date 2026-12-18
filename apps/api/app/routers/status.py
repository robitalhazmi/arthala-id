"""Public live data & MLOps observability status endpoint (``GET /v1/status``)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Literal

from fastapi import APIRouter, Request

from apps.api.app.core.db import ApiRepositoryProtocol
from apps.api.app.core.telemetry import API_DRIFT_DETECTED, API_QUARANTINE_ROWS_LATEST
from apps.api.app.ml.model_loader import DistressInferenceService
from apps.api.app.schemas.api import PipelineRunStatusItem, SystemStatusResponse

router = APIRouter(prefix="/v1", tags=["status"])


@router.get("/status", response_model=SystemStatusResponse)
async def get_system_status(request: Request) -> SystemStatusResponse:
    """Return ETL freshness, quarantine counts, active ML model version, and drift status."""
    repo: ApiRepositoryProtocol = request.app.state.repo
    inference: DistressInferenceService = request.app.state.inference

    db_ok = await repo.ping()
    snapshot: dict[str, Any]
    if db_ok:
        snapshot = await repo.get_system_status_snapshot()
    else:
        snapshot = {
            "pipelines": [],
            "total_rows_quarantined_recent": 0,
            "tickers_tracked": 0,
            "latest_screener_as_of": None,
            "screener_model_version": None,
        }

    pipelines = [
        PipelineRunStatusItem(
            run_id=str(p["run_id"]),
            pipeline_name=str(p["pipeline_name"]),
            status=str(p["status"]),
            rows_processed=int(p.get("rows_processed") or 0),
            rows_quarantined=int(p.get("rows_quarantined") or 0),
            watermark_value=(
                str(p["watermark_value"]) if p.get("watermark_value") is not None else None
            ),
            drift_detected=bool(p.get("drift_detected", False)),
            started_at=p.get("started_at"),
            finished_at=p.get("finished_at"),
        )
        for p in snapshot.get("pipelines", [])
    ]

    drift_run = next((p for p in pipelines if p.pipeline_name == "ml_drift_monitor"), None)
    drift_detected = bool(
        drift_run.drift_detected
        if drift_run is not None
        else any(p.drift_detected for p in pipelines)
    )
    last_drift_check = (
        (drift_run.finished_at or drift_run.started_at) if drift_run is not None else None
    )

    total_quarantined = int(snapshot.get("total_rows_quarantined_recent") or 0)
    API_QUARANTINE_ROWS_LATEST.set(total_quarantined)
    API_DRIFT_DETECTED.set(1.0 if drift_detected else 0.0)

    has_failed_pipeline = any(p.status == "FAILED" for p in pipelines)
    overall: Literal["healthy", "degraded"] = (
        "healthy" if (db_ok and not has_failed_pipeline) else "degraded"
    )

    active_version = (
        inference.model_version
        if inference.is_ml_model_loaded
        else str(snapshot.get("screener_model_version") or inference.model_version)
    )

    return SystemStatusResponse(
        overall_status=overall,
        checked_at_utc=datetime.now(tz=UTC),
        database_ok=db_ok,
        tickers_tracked=int(snapshot.get("tickers_tracked") or 0),
        latest_screener_as_of=snapshot.get("latest_screener_as_of"),
        active_model_version=active_version,
        model_source=inference.model_source,
        drift_detected=drift_detected,
        last_drift_check_at=last_drift_check,
        total_rows_quarantined_recent=total_quarantined,
        pipelines=pipelines,
    )
