"""Pydantic v2 runtime configuration for ``arthala-worker`` (250m VPS RAM budget)."""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class WorkerSettings(BaseSettings):
    """Environment-driven settings for the async Kafka consumer & ``@ArthalaIDBot`` worker."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = Field(default="local", alias="APP_ENV")
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")

    # Pooled Neon Postgres URL (`-pooler`) with small pool for 250m VPS memory limit.
    database_url: str = Field(
        default="postgresql://arthala:password@localhost:5432/arthala",
        alias="DATABASE_URL",
    )
    db_pool_min_size: int = Field(default=1, ge=1, le=5, alias="WORKER_DB_POOL_MIN_SIZE")
    db_pool_max_size: int = Field(default=3, ge=1, le=10, alias="WORKER_DB_POOL_MAX_SIZE")
    db_connect_timeout_seconds: float = Field(
        default=5.0,
        gt=0.5,
        le=30.0,
        alias="DB_CONNECT_TIMEOUT_SECONDS",
    )

    # Streaming (Aiven Kafka Free mTLS SSL in prod / Redpanda PLAINTEXT locally).
    kafka_bootstrap_servers: str = Field(
        default="localhost:9092",
        alias="KAFKA_BOOTSTRAP_SERVERS",
    )
    kafka_security_protocol: str = Field(
        default="PLAINTEXT",
        alias="KAFKA_SECURITY_PROTOCOL",
    )
    kafka_ssl_ca: str = Field(default="", alias="KAFKA_SSL_CA")
    kafka_ssl_cert: str = Field(default="", alias="KAFKA_SSL_CERT")
    kafka_ssl_key: str = Field(default="", alias="KAFKA_SSL_KEY")
    kafka_consumer_group: str = Field(
        default="arthala-worker",
        alias="KAFKA_CONSUMER_GROUP",
    )
    kafka_topic_ticks: str = Field(default="idx.ticks.raw", alias="KAFKA_TOPIC_TICKS")
    kafka_topic_disclosures: str = Field(
        default="idx.disclosures.raw",
        alias="KAFKA_TOPIC_DISCLOSURES",
    )
    kafka_topic_alerts: str = Field(default="alerts.dispatch", alias="KAFKA_TOPIC_ALERTS")
    kafka_topic_subscriptions: str = Field(
        default="user.subscription.updated",
        alias="KAFKA_TOPIC_SUBSCRIPTIONS",
    )
    kafka_publish_alert_audit: bool = Field(
        default=True,
        alias="WORKER_PUBLISH_ALERT_AUDIT",
    )
    kafka_reconnect_initial_seconds: float = Field(
        default=5.0,
        ge=0.05,
        le=60.0,
        alias="WORKER_KAFKA_RECONNECT_INITIAL_SECONDS",
    )
    kafka_reconnect_max_seconds: float = Field(
        default=60.0,
        ge=0.1,
        le=600.0,
        alias="WORKER_KAFKA_RECONNECT_MAX_SECONDS",
    )

    # Telegram Bot (@ArthalaIDBot)
    telegram_bot_token: str = Field(default="", alias="TELEGRAM_BOT_TOKEN")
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

    # Anomaly detection thresholds, online Z-score / Isolation Forest & alert deduplication
    anomaly_price_spike_pct: float = Field(
        default=5.0,
        gt=0.5,
        le=50.0,
        alias="WORKER_ANOMALY_PRICE_SPIKE_PCT",
    )
    anomaly_volume_spike_ratio: float = Field(
        default=2.5,
        gt=1.0,
        le=50.0,
        alias="WORKER_ANOMALY_VOLUME_SPIKE_RATIO",
    )
    anomaly_window_size: int = Field(
        default=60,
        ge=12,
        le=250,
        alias="WORKER_ANOMALY_WINDOW_SIZE",
    )
    anomaly_min_samples: int = Field(
        default=10,
        ge=5,
        le=100,
        alias="WORKER_ANOMALY_MIN_SAMPLES",
    )
    anomaly_zscore_threshold: float = Field(
        default=3.0,
        ge=1.5,
        le=10.0,
        alias="WORKER_ANOMALY_ZSCORE_THRESHOLD",
    )
    anomaly_iforest_trees: int = Field(
        default=24,
        ge=4,
        le=64,
        alias="WORKER_ANOMALY_IFOREST_TREES",
    )
    anomaly_iforest_threshold: float = Field(
        default=0.65,
        ge=0.5,
        le=0.95,
        alias="WORKER_ANOMALY_IFOREST_THRESHOLD",
    )
    anomaly_max_tracked_tickers: int = Field(
        default=512,
        ge=16,
        le=2048,
        alias="WORKER_ANOMALY_MAX_TRACKED_TICKERS",
    )
    alert_dedup_ttl_seconds: int = Field(
        default=3600,
        ge=0,
        le=86400,
        alias="WORKER_ALERT_DEDUP_TTL_SECONDS",
    )

    # Optional lightweight Prometheus scrape endpoint (0 disables HTTP server).
    worker_metrics_port: int = Field(default=9101, ge=0, le=65535, alias="WORKER_METRICS_PORT")

    def subscribed_topics(self) -> tuple[str, ...]:
        """Return the ordered tuple of Kafka topics consumed by ``arthala-worker``."""
        return (
            self.kafka_topic_ticks,
            self.kafka_topic_disclosures,
            self.kafka_topic_subscriptions,
        )


@lru_cache(maxsize=1)
def get_worker_settings() -> WorkerSettings:
    """Return cached ``WorkerSettings`` singleton."""
    return WorkerSettings()
