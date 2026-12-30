"""FastAPI application factory and lifespan for ``arthala-api`` (Task 3.1).

Engineered for the Coolify 1 vCPU / 2 GB VPS budget (``mem_limit: 450m``, ``--workers 1``):
- Opens one small PgBouncer-safe async Neon pool (``min_size=1, max_size=5``).
- Loads the active LightGBM + SHAP production bundle once at startup in a worker thread.
- Exposes OpenAPI v3 docs, ``GET /health``, ``GET /metrics`` (Prometheus), and v1 routes.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from apps.api.app.core.config import ApiSettings, get_api_settings
from apps.api.app.core.db import ApiRepositoryProtocol, PostgresApiRepository
from apps.api.app.core.developer_api import (
    DeveloperApiMiddleware,
    TieredSlidingWindowRateLimiter,
)
from apps.api.app.core.security import SlidingWindowRateLimiter
from apps.api.app.core.telemetry import (
    RequestCorrelationMiddleware,
    configure_structured_logging,
    setup_prometheus_metrics,
)
from apps.api.app.ml.model_loader import DistressInferenceService
from apps.api.app.routers import (
    auth,
    developer,
    dividends,
    health,
    predict,
    screener,
    status,
    tickers,
    watchlist,
)

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)


def create_app(
    *,
    settings: ApiSettings | None = None,
    repo: ApiRepositoryProtocol | None = None,
    inference: DistressInferenceService | None = None,
    load_model_on_startup: bool = True,
) -> FastAPI:
    """Create and configure the Arthala ID FastAPI application."""
    cfg = settings or get_api_settings()
    configure_structured_logging(cfg.log_level)

    active_repo: ApiRepositoryProtocol = repo or PostgresApiRepository(cfg)
    active_inference = inference or DistressInferenceService(cfg)

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        logger.info(
            "api.startup",
            env=cfg.app_env,
            version=cfg.api_version,
        )
        await active_repo.open()
        if load_model_on_startup and not active_inference.is_ml_model_loaded:
            await active_inference.load_startup()
        yield
        await active_repo.close()
        logger.info("api.shutdown")

    application = FastAPI(
        title="Arthala ID API",
        description=(
            "IDX Fundamental, Dividend & MLOps Intelligence Platform — by Robit Al Hazmi. "
            "Backed by Neon Lakebase Postgres, S3 Medallion Lakehouse, and LightGBM + SHAP."
        ),
        version=cfg.api_version,
        lifespan=lifespan,
    )

    application.state.settings = cfg
    application.state.repo = active_repo
    application.state.inference = active_inference
    application.state.auth_rate_limiter = SlidingWindowRateLimiter(
        max_requests=cfg.auth_rate_limit_max_requests,
        window_seconds=cfg.auth_rate_limit_window_seconds,
    )
    application.state.api_rate_limiter = TieredSlidingWindowRateLimiter()

    # Middleware runs outermost-first (last registered wraps first):
    # CORSMiddleware -> RequestCorrelationMiddleware -> DeveloperApiMiddleware -> route handler.
    application.add_middleware(DeveloperApiMiddleware)
    application.add_middleware(RequestCorrelationMiddleware)
    application.add_middleware(
        CORSMiddleware,
        allow_origins=cfg.cors_origin_list(),
        allow_credentials=True,
        allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        allow_headers=["*"],
        expose_headers=[
            "X-Request-ID",
            "X-RateLimit-Limit",
            "X-RateLimit-Remaining",
            "X-RateLimit-Reset",
            "X-Arthala-Daily-Quota",
            "X-Arthala-Daily-Remaining",
            "X-Arthala-Key-Prefix",
            "Retry-After",
        ],
    )

    application.include_router(health.router)
    application.include_router(auth.router)
    application.include_router(developer.router)
    application.include_router(screener.router)
    application.include_router(tickers.router)
    application.include_router(predict.router)
    application.include_router(watchlist.router)
    application.include_router(dividends.router)
    application.include_router(status.router)

    setup_prometheus_metrics(application)
    return application


app = create_app()
