"""Async runtime entrypoint for ``arthala-worker`` (Kafka consumer + ``@ArthalaIDBot``).

Target Coolify VPS budget: ``mem_limit: 250m`` (zero ML/pandas/pyarrow dependencies).
Launch locally via: ``uv run python -m apps.worker.worker.main``
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal

import structlog
from prometheus_client import start_http_server

from apps.worker.worker.anomaly_rules import AlertRuleEngine
from apps.worker.worker.config import WorkerSettings, get_worker_settings
from apps.worker.worker.db import PostgresWorkerRepository
from apps.worker.worker.kafka_consumer import KafkaAlertConsumer, WorkerEventProcessor
from apps.worker.worker.telegram_bot import ArthalaTelegramBot, TelegramCommandService

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)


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
        start_http_server(cfg.worker_metrics_port)
        logger.info("worker.metrics_server_started", port=cfg.worker_metrics_port)

    repo = PostgresWorkerRepository(cfg)
    commands = TelegramCommandService(settings=cfg, repo=repo)
    bot = ArthalaTelegramBot(settings=cfg, command_service=commands)
    rules = AlertRuleEngine(
        price_spike_pct=cfg.anomaly_price_spike_pct,
        volume_spike_ratio=cfg.anomaly_volume_spike_ratio,
        dedup_ttl_seconds=cfg.alert_dedup_ttl_seconds,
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
        await consumer.start()
        await consumer.run_until_stopped(effective_stop)
    finally:
        await consumer.stop()
        await bot.stop()
        await repo.close()
        logger.info("worker.stopped")


def main() -> int:
    """CLI entrypoint for ``python -m apps.worker.worker.main``."""
    asyncio.run(run_worker())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
