"""Pydantic v2 runtime configuration for the Arthala ID FastAPI service."""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class ApiSettings(BaseSettings):
    """Environment-driven settings for ``arthala-api`` (1 vCPU / 450m RAM Coolify target)."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = Field(default="local", alias="APP_ENV")
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")
    api_version: str = Field(default="0.1.0", alias="API_VERSION")

    # Pooled Neon Postgres URL (`-pooler`) for low-latency OLTP web serving.
    database_url: str = Field(
        default="postgresql://arthala:password@localhost:5432/arthala",
        alias="DATABASE_URL",
    )
    db_pool_min_size: int = Field(default=1, ge=1, le=10, alias="DB_POOL_MIN_SIZE")
    db_pool_max_size: int = Field(default=5, ge=1, le=20, alias="DB_POOL_MAX_SIZE")
    db_connect_timeout_seconds: float = Field(
        default=5.0,
        gt=0.5,
        le=30.0,
        alias="DB_CONNECT_TIMEOUT_SECONDS",
    )

    # S3-compatible Lakehouse (Backblaze B2 / Cloudflare R2 / MinIO) for price Parquet + ML bundle.
    r2_endpoint_url: str = Field(default="http://localhost:9000", alias="R2_ENDPOINT_URL")
    r2_access_key_id: str = Field(default="arthala", alias="R2_ACCESS_KEY_ID")
    r2_secret_access_key: str = Field(default="password", alias="R2_SECRET_ACCESS_KEY")
    r2_bucket: str = Field(default="arthala-lakehouse", alias="R2_BUCKET")
    r2_region: str = Field(default="auto", alias="R2_REGION")

    # ML inference model resolution (loaded once at FastAPI startup to fit inside 450m RAM).
    mlflow_model_name: str = Field(default="arthala-distress-lgbm", alias="MLFLOW_MODEL_NAME")
    api_model_bundle_path: str = Field(default="", alias="API_MODEL_BUNDLE_PATH")
    api_load_model_from_s3: bool = Field(default=True, alias="API_LOAD_MODEL_FROM_S3")
    api_price_cache_ttl_seconds: int = Field(
        default=900,
        ge=0,
        le=86400,
        alias="API_PRICE_CACHE_TTL_SECONDS",
    )

    # Auth, CORS & Telegram linking.
    api_cors_origins: str = Field(
        default="http://localhost:3000",
        alias="API_CORS_ORIGINS",
    )
    api_jwt_secret: str = Field(
        default="arthala-local-dev-jwt-secret-change-in-prod",
        alias="API_JWT_SECRET",
    )
    api_jwt_issuer: str = Field(default="arthala-id", alias="API_JWT_ISSUER")
    api_jwt_expires_seconds: int = Field(
        default=60 * 60 * 24 * 7,
        ge=300,
        le=60 * 60 * 24 * 30,
        alias="API_JWT_EXPIRES_SECONDS",
    )
    auth_rate_limit_window_seconds: int = Field(
        default=60,
        ge=10,
        le=3600,
        alias="AUTH_RATE_LIMIT_WINDOW_SECONDS",
    )
    auth_rate_limit_max_requests: int = Field(
        default=10,
        ge=1,
        le=200,
        alias="AUTH_RATE_LIMIT_MAX_REQUESTS",
    )
    # v2 Pro Developer API tier quotas & public IP sliding-window rate limits (Task 6.4).
    api_public_rate_limit_window_seconds: int = Field(
        default=60,
        ge=10,
        le=3600,
        alias="API_PUBLIC_RATE_LIMIT_WINDOW_SECONDS",
    )
    api_public_rate_limit_max_requests: int = Field(
        default=60,
        ge=1,
        le=10000,
        alias="API_PUBLIC_RATE_LIMIT_MAX_REQUESTS",
    )
    api_free_key_rate_limit_per_min: int = Field(
        default=30,
        ge=1,
        le=1000,
        alias="API_FREE_KEY_RATE_LIMIT_PER_MIN",
    )
    api_free_key_daily_quota: int = Field(
        default=500,
        ge=1,
        le=100000,
        alias="API_FREE_KEY_DAILY_QUOTA",
    )
    api_free_max_active_keys: int = Field(
        default=1,
        ge=1,
        le=10,
        alias="API_FREE_MAX_ACTIVE_KEYS",
    )
    api_pro_key_rate_limit_per_min: int = Field(
        default=120,
        ge=1,
        le=10000,
        alias="API_PRO_KEY_RATE_LIMIT_PER_MIN",
    )
    api_pro_key_daily_quota: int = Field(
        default=10000,
        ge=1,
        le=1000000,
        alias="API_PRO_KEY_DAILY_QUOTA",
    )
    api_pro_max_active_keys: int = Field(
        default=5,
        ge=1,
        le=50,
        alias="API_PRO_MAX_ACTIVE_KEYS",
    )
    telegram_bot_username: str = Field(
        default="ArthalaIDBot",
        alias="NEXT_PUBLIC_TELEGRAM_BOT_USERNAME",
    )
    telegram_link_token_ttl_seconds: int = Field(
        default=900,
        ge=60,
        le=3600,
        alias="TELEGRAM_LINK_TOKEN_TTL_SECONDS",
    )

    def cors_origin_list(self) -> list[str]:
        """Parse comma-separated ``API_CORS_ORIGINS`` into a clean list."""
        origins = [item.strip() for item in self.api_cors_origins.split(",") if item.strip()]
        return origins or ["http://localhost:3000"]


@lru_cache(maxsize=1)
def get_api_settings() -> ApiSettings:
    """Return cached ``ApiSettings`` singleton for runtime dependency injection."""
    return ApiSettings()
