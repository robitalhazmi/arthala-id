"""Structured JSON logging (`structlog`), correlation IDs, and Prometheus telemetry."""

from __future__ import annotations

import logging
import resource
import sys
import time
import uuid
from collections.abc import Awaitable, Callable, Iterator
from pathlib import Path

import structlog
from fastapi import FastAPI, Request, Response
from prometheus_client import REGISTRY, CollectorRegistry, Counter, Gauge, Histogram
from prometheus_client.core import GaugeMetricFamily
from prometheus_client.metrics_core import Metric
from prometheus_client.registry import Collector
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
_CGROUP_UNLIMITED_SENTINEL = 1 << 60


def _read_int_file(path: Path) -> int | None:
    try:
        raw = path.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    if not raw or raw.lower() == "max":
        return None
    try:
        value = int(raw)
    except ValueError:
        return None
    return value if value >= 0 else None


def _read_cgroup_v2_inactive_file(cgroup_root: Path) -> int:
    stat_path = cgroup_root / "memory.stat"
    try:
        lines = stat_path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return 0
    for line in lines:
        key, _, val = line.partition(" ")
        if key == "inactive_file":
            try:
                return max(0, int(val.strip()))
            except ValueError:
                return 0
    return 0


def read_cgroup_memory_snapshot(
    cgroup_root: Path = Path("/sys/fs/cgroup"),
) -> tuple[int | None, int | None]:
    """Return ``(working_set_bytes, limit_bytes)`` from Linux cgroup v2/v1 or process RSS."""
    v2_current = _read_int_file(cgroup_root / "memory.current")
    if v2_current is not None:
        inactive_file = _read_cgroup_v2_inactive_file(cgroup_root)
        usage = max(0, v2_current - inactive_file)
        v2_limit = _read_int_file(cgroup_root / "memory.max")
        limit = (
            v2_limit
            if (v2_limit is not None and 0 < v2_limit < _CGROUP_UNLIMITED_SENTINEL)
            else None
        )
        return usage, limit

    v1_current = _read_int_file(cgroup_root / "memory" / "memory.usage_in_bytes")
    if v1_current is not None:
        v1_limit = _read_int_file(cgroup_root / "memory" / "memory.limit_in_bytes")
        limit = (
            v1_limit
            if (v1_limit is not None and 0 < v1_limit < _CGROUP_UNLIMITED_SENTINEL)
            else None
        )
        return v1_current, limit

    # Local non-container fallback: report process RSS with no artificial cgroup cap.
    ru_maxrss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rss_bytes = ru_maxrss if sys.platform == "darwin" else ru_maxrss * 1024
    return max(0, int(rss_bytes)), None


class ContainerMemoryCollector(Collector):
    """Zero-privilege Prometheus collector exposing Docker cgroup memory usage vs hard cap."""

    def __init__(
        self,
        service_name: str,
        *,
        cgroup_root: Path = Path("/sys/fs/cgroup"),
    ) -> None:
        self._service_name = service_name
        self._cgroup_root = cgroup_root

    def describe(self) -> Iterator[Metric]:
        yield GaugeMetricFamily(
            "arthala_container_memory_usage_bytes",
            "Current container working-set memory usage in bytes (Linux cgroup v2/v1)",
            labels=["service"],
        )
        yield GaugeMetricFamily(
            "arthala_container_memory_limit_bytes",
            "Configured Docker container hard memory limit in bytes (Linux cgroup v2/v1)",
            labels=["service"],
        )
        yield GaugeMetricFamily(
            "arthala_container_memory_utilization_ratio",
            "Container memory utilization ratio (usage_bytes / limit_bytes, 0.0-1.0)",
            labels=["service"],
        )

    def collect(self) -> Iterator[Metric]:
        usage_bytes, limit_bytes = read_cgroup_memory_snapshot(self._cgroup_root)
        usage_family = GaugeMetricFamily(
            "arthala_container_memory_usage_bytes",
            "Current container working-set memory usage in bytes (Linux cgroup v2/v1)",
            labels=["service"],
        )
        limit_family = GaugeMetricFamily(
            "arthala_container_memory_limit_bytes",
            "Configured Docker container hard memory limit in bytes (Linux cgroup v2/v1)",
            labels=["service"],
        )
        ratio_family = GaugeMetricFamily(
            "arthala_container_memory_utilization_ratio",
            "Container memory utilization ratio (usage_bytes / limit_bytes, 0.0-1.0)",
            labels=["service"],
        )
        if usage_bytes is not None:
            usage_family.add_metric([self._service_name], float(usage_bytes))
        if limit_bytes is not None and limit_bytes > 0:
            limit_family.add_metric([self._service_name], float(limit_bytes))
            if usage_bytes is not None:
                ratio_family.add_metric([self._service_name], usage_bytes / limit_bytes)
        yield usage_family
        yield limit_family
        yield ratio_family


def register_container_memory_collector(
    service_name: str = "arthala-api",
    *,
    registry: CollectorRegistry = REGISTRY,
    cgroup_root: Path = Path("/sys/fs/cgroup"),
) -> bool:
    """Idempotently register ``ContainerMemoryCollector`` on ``registry``."""
    collector = ContainerMemoryCollector(service_name, cgroup_root=cgroup_root)
    try:
        registry.register(collector)
    except ValueError:
        return False
    return True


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
    register_container_memory_collector("arthala-api")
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
