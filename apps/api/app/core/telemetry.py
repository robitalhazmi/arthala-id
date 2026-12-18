"""Structured JSON logging (`structlog`), correlation IDs, and Prometheus telemetry."""

from __future__ import annotations

import logging
import time
import uuid
from collections.abc import Awaitable, Callable

import structlog
from fastapi import FastAPI, Request, Response
from prometheus_client import Counter, Gauge, Histogram
from prometheus_fastapi_instrumentator import Instrumentator
from starlette.middleware.base import BaseHTTPMiddleware

CORRELATION_ID_HEADER = "X-Request-ID"

API_PREDICTIONS_TOTAL = Counter(
    "arthala_api_predictions_total",
    "Total online distress predictions served by POST /v1/predict/distress",
    labelnames=("risk_tier", "model_source"),
)
API_PREDICTION_LATENCY_SECONDS = Histogram(
    "arthala_api_prediction_latency_seconds",
    "Latency of LightGBM + SHAP online inference in seconds",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
)
API_ACTIVE_MODEL_INFO = Gauge(
    "arthala_api_active_model_info",
    "Active distress ML model loaded in arthala-api (value=1)",
    labelnames=("model_version", "model_source"),
)
API_QUARANTINE_ROWS_LATEST = Gauge(
    "arthala_api_quarantine_rows_latest",
    "Most recently observed quarantined row count from pipeline_runs",
)
API_DRIFT_DETECTED = Gauge(
    "arthala_api_drift_detected",
    "Latest Evidently feature drift status observed via Neon pipeline_runs (1=drift, 0=ok)",
)

_active_model_labels: tuple[str, str] | None = None


def configure_structured_logging(log_level: str = "INFO") -> None:
    """Configure ``structlog`` to emit structured JSON logs with correlation context."""
    numeric_level = getattr(logging, log_level.upper(), logging.INFO)
    logging.basicConfig(level=numeric_level, format="%(message)s")
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(numeric_level),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=False,
    )


def record_active_model_metric(*, model_version: str, model_source: str) -> None:
    """Update ``arthala_api_active_model_info`` cleanly without leaving stale label sets."""
    global _active_model_labels
    if _active_model_labels is not None and _active_model_labels != (model_version, model_source):
        prev_ver, prev_src = _active_model_labels
        API_ACTIVE_MODEL_INFO.labels(model_version=prev_ver, model_source=prev_src).set(0)
    API_ACTIVE_MODEL_INFO.labels(model_version=model_version, model_source=model_source).set(1)
    _active_model_labels = (model_version, model_source)


class RequestCorrelationMiddleware(BaseHTTPMiddleware):
    """Attach a correlation ID to every request/response and emit structured access logs."""

    async def dispatch(
        self,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        req_id = request.headers.get(CORRELATION_ID_HEADER, "").strip() or uuid.uuid4().hex[:16]
        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(
            request_id=req_id,
            method=request.method,
            path=request.url.path,
        )
        log = structlog.get_logger("arthala.api.http")
        started = time.perf_counter()
        try:
            response = await call_next(request)
        except Exception:
            elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
            log.exception("http.request_failed", duration_ms=elapsed_ms)
            raise

        elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
        response.headers[CORRELATION_ID_HEADER] = req_id
        if request.url.path != "/metrics":
            log.info(
                "http.request_completed",
                status_code=response.status_code,
                duration_ms=elapsed_ms,
            )
        return response


def setup_prometheus_metrics(app: FastAPI) -> None:
    """Instrument FastAPI routes and expose Prometheus metrics on ``GET /metrics``."""
    instrumentator = Instrumentator(
        should_group_status_codes=False,
        should_ignore_untemplated=True,
        should_respect_env_var=False,
        excluded_handlers=["/metrics"],
    )
    instrumentator.instrument(app).expose(
        app,
        endpoint="/metrics",
        include_in_schema=False,
    )
