"""Async runtime entrypoint for ``arthala-worker`` (Kafka consumer + ``@ArthalaIDBot``).

Target Coolify VPS budget: ``mem_limit: 250m`` (zero ML/pandas/pyarrow dependencies).
Launch locally via: ``uv run python -m apps.worker.worker.main``
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
from typing import Protocol

import structlog
from prometheus_client import start_http_server

from apps.worker.worker.anomaly_rules import AlertRuleEngine
from apps.worker.worker.config import WorkerSettings, get_worker_settings
from apps.worker.worker.db import PostgresWorkerRepository
from apps.worker.worker.kafka_consumer import (
    WORKER_KAFKA_CONNECTED,
    WORKER_KAFKA_RECONNECTS_TOTAL,
    KafkaAlertConsumer,
    WorkerEventProcessor,
    register_worker_container_memory_collector,
)
from apps.worker.worker.telegram_bot import ArthalaTelegramBot, TelegramCommandService

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)


class KafkaConsumerLifecycleProtocol(Protocol):
    """Minimal async lifecycle interface supervised by the backoff reconnect loop."""

    async def start(self) -> None: ...

    async def run_until_stopped(self, stop_event: asyncio.Event) -> None: ...

    async def stop(self) -> None: ...


async def run_kafka_consumer_with_backoff(
    consumer: KafkaConsumerLifecycleProtocol,
    *,
    stop_event: asyncio.Event,
    bootstrap_servers: str,
    initial_backoff_seconds: float = 5.0,
    max_backoff_seconds: float = 60.0,
) -> None:
    """Supervise the Kafka consumer with exponential backoff so ``@ArthalaIDBot`` stays online.

    If ``bootstrap_servers`` is blank, Kafka consumption is cleanly disabled while the
    worker continues serving Telegram commands until ``stop_event`` is set.
    """
    if not bootstrap_servers.strip():
        WORKER_KAFKA_CONNECTED.set(0)
        logger.warning("worker.kafka_consumer_disabled", reason="empty_bootstrap_servers")
        await stop_event.wait()
        return

    base_delay = max(initial_backoff_seconds, 0.01)
    cap_delay = max(max_backoff_seconds, base_delay)
    backoff = base_delay
    attempt = 0

    while not stop_event.is_set():
        connected = False
        delay = min(backoff, cap_delay)
        try:
            await consumer.start()
            connected = True
            backoff = base_delay
            attempt = 0
            await consumer.run_until_stopped(stop_event)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            attempt += 1
            reason = type(exc).__name__
            WORKER_KAFKA_CONNECTED.set(0)
            WORKER_KAFKA_RECONNECTS_TOTAL.labels(reason=reason).inc()
            delay = min(backoff, cap_delay)
            backoff = min(backoff * 2.0, cap_delay)
            logger.warning(
                "worker.kafka_reconnect_scheduled",
                attempt=attempt,
                retry_in_seconds=round(delay, 2),
                was_connected=connected,
                error_type=reason,
                error=str(exc),
            )
        finally:
            try:
                await consumer.stop()
            except Exception as stop_exc:
                logger.warning(
                    "worker.kafka_stop_error",
                    error_type=type(stop_exc).__name__,
                    error=str(stop_exc),
                )

        if stop_event.is_set():
            break

        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=delay)


def configure_worker_logging(log_level: str = "INFO") -> None:
    """Configure ``structlog`` structured JSON logs for ``arthala-worker``."""
    numeric_level = getattr(logging, log_level.upper(), logging.INFO)
    logging.basicConfig(level=numeric_level, format="%(message)s")
    # Never log full Telegram Bot API request URLs (which embed TELEGRAM_BOT_TOKEN)
    # to container stdout or Grafana Cloud Loki via python-telegram-bot's httpx client.
    http_client_level = max(numeric_level, logging.WARNING)
    logging.getLogger("httpx").setLevel(http_client_level)
    logging.getLogger("httpcore").setLevel(http_client_level)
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


async def run_worker(
    settings: WorkerSettings | None = None,
    *,
    stop_event: asyncio.Event | None = None,
) -> None:
    """Run the Neon pool, ``@ArthalaIDBot`` polling, and Aiven Kafka consumer concurrently."""
    cfg = settings or get_worker_settings()
    configure_worker_logging(cfg.log_level)

    if cfg.worker_metrics_port > 0:
        register_worker_container_memory_collector("arthala-worker")
        start_http_server(cfg.worker_metrics_port)
        logger.info("worker.metrics_server_started", port=cfg.worker_metrics_port)

    repo = PostgresWorkerRepository(cfg)
    commands = TelegramCommandService(settings=cfg, repo=repo)
    bot = ArthalaTelegramBot(settings=cfg, command_service=commands)
    rules = AlertRuleEngine(
        price_spike_pct=cfg.anomaly_price_spike_pct,
        volume_spike_ratio=cfg.anomaly_volume_spike_ratio,
        dedup_ttl_seconds=cfg.alert_dedup_ttl_seconds,
        anomaly_window_size=cfg.anomaly_window_size,
        anomaly_min_samples=cfg.anomaly_min_samples,
        anomaly_zscore_threshold=cfg.anomaly_zscore_threshold,
        anomaly_iforest_trees=cfg.anomaly_iforest_trees,
        anomaly_iforest_threshold=cfg.anomaly_iforest_threshold,
        anomaly_max_tracked_tickers=cfg.anomaly_max_tracked_tickers,
    )
    processor = WorkerEventProcessor(
        settings=cfg,
        repo=repo,
        rule_engine=rules,
        sender=bot,
    )
    consumer = KafkaAlertConsumer(settings=cfg, processor=processor)

    effective_stop = stop_event or asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, effective_stop.set)

    logger.info(
        "worker.starting",
        env=cfg.app_env,
        kafka_bootstrap=cfg.kafka_bootstrap_servers,
        topics=list(cfg.subscribed_topics()),
    )
    await repo.open()
    try:
        await bot.start()
        await run_kafka_consumer_with_backoff(
            consumer,
            stop_event=effective_stop,
            bootstrap_servers=cfg.kafka_bootstrap_servers,
            initial_backoff_seconds=cfg.kafka_reconnect_initial_seconds,
            max_backoff_seconds=cfg.kafka_reconnect_max_seconds,
        )
    finally:
        await bot.stop()
        await repo.close()
        logger.info("worker.stopped")


def main() -> int:
    """CLI entrypoint for ``python -m apps.worker.worker.main``."""
    asyncio.run(run_worker())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
