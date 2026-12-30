"""Async Aiven Kafka / Redpanda consumer & real-time alert dispatcher (Task 3.4)."""

from __future__ import annotations

import asyncio
import base64
import binascii
import contextlib
import json
import os
import resource
import ssl
import sys
import tempfile
import time
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, Protocol

import structlog
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from prometheus_client import REGISTRY, CollectorRegistry, Counter, Gauge
from prometheus_client.core import GaugeMetricFamily
from prometheus_client.metrics_core import Metric
from prometheus_client.registry import Collector
from pydantic import ValidationError

from apps.worker.worker.anomaly_rules import (
    AlertRuleEngine,
    DetectedAlert,
    DisclosurePayload,
    SubscriptionUpdatedPayload,
    TickPayload,
    WatchlistSubscriber,
    format_subscription_welcome,
)
from apps.worker.worker.config import WorkerSettings
from apps.worker.worker.db import WorkerRepositoryProtocol, normalize_ticker_symbol
from apps.worker.worker.telegram_bot import AlertSenderProtocol

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

WORKER_KAFKA_MESSAGES_TOTAL = Counter(
    "worker_kafka_messages_consumed_total",
    "Total Kafka messages processed by arthala-worker",
    labelnames=("topic", "outcome"),
)
WORKER_ALERTS_DISPATCHED_TOTAL = Counter(
    "worker_alerts_dispatched_total",
    "Total real-time Telegram alerts dispatched to PRO subscribers",
    labelnames=("alert_type", "severity"),
)
WORKER_ALERTS_DEFERRED_FREE_TOTAL = Counter(
    "worker_alerts_deferred_free_total",
    "Total alerts deferred to daily EOD digest for FREE tier subscribers",
    labelnames=("alert_type",),
)
WORKER_LAST_MESSAGE_TIMESTAMP = Gauge(
    "worker_last_kafka_message_timestamp_seconds",
    "Unix timestamp of the most recent Kafka message consumed by arthala-worker",
)
WORKER_KAFKA_CONNECTED = Gauge(
    "worker_kafka_connected",
    "1 when arthala-worker has an active Kafka consumer connection, else 0",
)
WORKER_KAFKA_RECONNECTS_TOTAL = Counter(
    "worker_kafka_reconnects_total",
    "Total Kafka consumer connect/reconnect failures handled by the backoff supervisor",
    labelnames=("reason",),
)
WORKER_KAFKA_CONSUMER_LAG = Gauge(
    "worker_kafka_consumer_lag",
    "Current Kafka consumer offset lag (end_offset - position) per topic partition",
    labelnames=("topic", "partition"),
)
WORKER_KAFKA_CONSUMER_LAG_TOTAL = Gauge(
    "worker_kafka_consumer_lag_total",
    "Aggregate Kafka consumer offset lag across all assigned partitions",
)
WORKER_KAFKA_HIGHWATER_OFFSET = Gauge(
    "worker_kafka_highwater_offset",
    "Latest Kafka partition end (high-watermark) offset observed by arthala-worker",
    labelnames=("topic", "partition"),
)

_CGROUP_UNLIMITED_SENTINEL = 1 << 60


def _read_cgroup_int(path: Path) -> int | None:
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


def _read_worker_cgroup_memory(
    cgroup_root: Path = Path("/sys/fs/cgroup"),
) -> tuple[int | None, int | None]:
    """Read Linux cgroup v2/v1 container memory usage & hard cap without Docker socket access."""
    v2_current = _read_cgroup_int(cgroup_root / "memory.current")
    if v2_current is not None:
        inactive_file = 0
        with contextlib.suppress(OSError):
            for line in (cgroup_root / "memory.stat").read_text(encoding="utf-8").splitlines():
                key, _, val = line.partition(" ")
                if key == "inactive_file":
                    with contextlib.suppress(ValueError):
                        inactive_file = max(0, int(val.strip()))
                    break
        v2_limit = _read_cgroup_int(cgroup_root / "memory.max")
        limit = (
            v2_limit
            if (v2_limit is not None and 0 < v2_limit < _CGROUP_UNLIMITED_SENTINEL)
            else None
        )
        return max(0, v2_current - inactive_file), limit

    v1_current = _read_cgroup_int(cgroup_root / "memory" / "memory.usage_in_bytes")
    if v1_current is not None:
        v1_limit = _read_cgroup_int(cgroup_root / "memory" / "memory.limit_in_bytes")
        limit = (
            v1_limit
            if (v1_limit is not None and 0 < v1_limit < _CGROUP_UNLIMITED_SENTINEL)
            else None
        )
        return v1_current, limit

    ru_maxrss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rss_bytes = ru_maxrss if sys.platform == "darwin" else ru_maxrss * 1024
    return max(0, int(rss_bytes)), None


class WorkerContainerMemoryCollector(Collector):
    """Lightweight cgroup memory collector for ``arthala-worker`` (zero cross-service imports)."""

    def __init__(
        self,
        service_name: str = "arthala-worker",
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
        usage_bytes, limit_bytes = _read_worker_cgroup_memory(self._cgroup_root)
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


def register_worker_container_memory_collector(
    service_name: str = "arthala-worker",
    *,
    registry: CollectorRegistry = REGISTRY,
    cgroup_root: Path = Path("/sys/fs/cgroup"),
) -> bool:
    """Idempotently register ``WorkerContainerMemoryCollector`` on ``registry``."""
    collector = WorkerContainerMemoryCollector(service_name, cgroup_root=cgroup_root)
    try:
        registry.register(collector)
    except ValueError:
        return False
    return True


@dataclass(frozen=True, slots=True)
class IncomingKafkaRecord:
    """Minimal normalized Kafka record representation for live & mocked consumers."""

    topic: str
    key: bytes | None
    value: bytes
    partition: int = 0
    offset: int = 0


@dataclass(frozen=True, slots=True)
class MessageProcessOutcome:
    """Summary returned after processing a single Kafka message."""

    topic: str
    status: Literal["processed", "no_alert", "invalid"]
    realtime_sent: int = 0
    deferred_free: int = 0
    skipped: int = 0
    alert_type: str | None = None


class AuditPublisherProtocol(Protocol):
    """Optional async publisher for ``alerts.dispatch`` audit events."""

    async def publish_alert(self, *, key: bytes, value: bytes) -> None: ...


def _resolve_pem_content(raw_or_path: str, *, label: str) -> str:
    """Resolve inline PEM, base64-encoded PEM, or a local PEM file path."""
    cleaned = raw_or_path.strip()
    if len(cleaned) >= 2 and cleaned[0] == cleaned[-1] and cleaned[0] in {'"', "'"}:
        cleaned = cleaned[1:-1].strip()
    if not cleaned:
        raise ValueError(f"Missing required Kafka SSL credential: {label}")
    if "-----BEGIN" in cleaned:
        return cleaned.replace("\\r\\n", "\n").replace("\\n", "\n").replace("\r\n", "\n")

    compact = "".join(cleaned.split())
    try:
        decoded = base64.b64decode(compact, validate=True).decode("utf-8")
    except (binascii.Error, UnicodeDecodeError):
        decoded = ""
    if "-----BEGIN" in decoded:
        return decoded.replace("\r\n", "\n")

    path = Path(cleaned)
    try:
        is_existing_file = path.exists() and path.is_file()
    except OSError:
        is_existing_file = False
    if is_existing_file:
        return path.read_text(encoding="utf-8")
    raise FileNotFoundError(
        f"Kafka SSL credential '{label}' is neither inline PEM, "
        "base64 PEM, nor an existing file path"
    )


def build_kafka_ssl_context(
    *,
    ca_source: str,
    cert_source: str,
    key_source: str,
) -> ssl.SSLContext:
    """Build an mTLS ``ssl.SSLContext`` for Aiven Kafka from PEM paths or inline PEM strings."""
    ca_pem = _resolve_pem_content(ca_source, label="KAFKA_SSL_CA")
    cert_pem = _resolve_pem_content(cert_source, label="KAFKA_SSL_CERT")
    key_pem = _resolve_pem_content(key_source, label="KAFKA_SSL_KEY")

    ctx = ssl.create_default_context(purpose=ssl.Purpose.SERVER_AUTH, cadata=ca_pem)
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED

    with tempfile.TemporaryDirectory() as tmp_dir:
        cert_file = Path(tmp_dir) / "service.cert"
        key_file = Path(tmp_dir) / "service.key"
        cert_file.write_text(cert_pem, encoding="utf-8")
        key_file.write_text(key_pem, encoding="utf-8")
        os.chmod(cert_file, 0o600)
        os.chmod(key_file, 0o600)
        ctx.load_cert_chain(certfile=str(cert_file), keyfile=str(key_file))

    return ctx


def _rows_to_subscribers(rows: list[dict[str, Any]]) -> list[WatchlistSubscriber]:
    subscribers: list[WatchlistSubscriber] = []
    for row in rows:
        chat_id = row.get("telegram_chat_id")
        if chat_id is None:
            continue
        raw_lang = str(row.get("preferred_lang") or "en").lower()
        lang: Literal["en", "id"] = "id" if raw_lang == "id" else "en"
        raw_tier = str(row.get("plan_tier") or "FREE").upper()
        tier: Literal["FREE", "PRO"] = "PRO" if raw_tier == "PRO" else "FREE"
        subscribers.append(
            WatchlistSubscriber(
                user_id=str(row["user_id"]),
                email=str(row.get("email") or ""),
                preferred_lang=lang,
                telegram_chat_id=int(chat_id),
                plan_tier=tier,
                pro_expires_at=row.get("pro_expires_at"),
                ticker=str(row["ticker"]),
                alert_on_disclosure=bool(row.get("alert_on_disclosure", True)),
                alert_on_anomaly=bool(row.get("alert_on_anomaly", True)),
                alert_on_dividend=bool(row.get("alert_on_dividend", True)),
                alert_on_risk_shift=bool(row.get("alert_on_risk_shift", True)),
            )
        )
    return subscribers


class WorkerEventProcessor:
    """Routes Kafka messages through ``AlertRuleEngine``, Neon watchlists, and Telegram."""

    def __init__(
        self,
        *,
        settings: WorkerSettings,
        repo: WorkerRepositoryProtocol,
        rule_engine: AlertRuleEngine,
        sender: AlertSenderProtocol,
        audit_publisher: AuditPublisherProtocol | None = None,
    ) -> None:
        self._settings = settings
        self._repo = repo
        self._rules = rule_engine
        self._sender = sender
        self._audit = audit_publisher

    async def _fan_out_alert(self, alert: DetectedAlert) -> MessageProcessOutcome:
        watcher_rows = await self._repo.get_watchers_for_ticker(alert.ticker)
        subscribers = _rows_to_subscribers(watcher_rows)
        decisions = self._rules.plan_dispatches(alert, subscribers)

        realtime_sent = 0
        deferred_free = 0
        skipped = 0

        for dec in decisions:
            if dec.action == "SEND_REALTIME":
                await self._sender.send_message(dec.telegram_chat_id, dec.message_text)
                realtime_sent += 1
                WORKER_ALERTS_DISPATCHED_TOTAL.labels(
                    alert_type=alert.alert_type,
                    severity=alert.severity,
                ).inc()
                if self._audit is not None:
                    audit_payload = {
                        "user_id": dec.user_id,
                        "telegram_chat_id": dec.telegram_chat_id,
                        "ticker": alert.ticker,
                        "alert_type": alert.alert_type,
                        "severity": alert.severity,
                        "category": alert.category,
                        "plan_tier": dec.plan_tier,
                        "anomaly_score": alert.anomaly_score,
                        "z_score": alert.z_score,
                        "urgency_score": alert.urgency_score,
                        "detectors": list(alert.detectors),
                        "matched_signals": list(alert.matched_signals),
                        "dispatched_at_utc": datetime.now(tz=UTC).isoformat(),
                    }
                    await self._audit.publish_alert(
                        key=alert.ticker.encode("utf-8"),
                        value=json.dumps(audit_payload).encode("utf-8"),
                    )
            elif dec.action == "DEFER_EOD_FREE":
                deferred_free += 1
                WORKER_ALERTS_DEFERRED_FREE_TOTAL.labels(alert_type=alert.alert_type).inc()
            else:
                skipped += 1

        logger.info(
            "worker.alert_processed",
            ticker=alert.ticker,
            alert_type=alert.alert_type,
            severity=alert.severity,
            category=alert.category,
            anomaly_score=alert.anomaly_score,
            z_score=alert.z_score,
            urgency_score=alert.urgency_score,
            detectors=list(alert.detectors),
            realtime_sent=realtime_sent,
            deferred_free=deferred_free,
            skipped=skipped,
        )
        return MessageProcessOutcome(
            topic=(
                self._settings.kafka_topic_ticks
                if alert.alert_type == "TICK_ANOMALY"
                else self._settings.kafka_topic_disclosures
            ),
            status="processed",
            realtime_sent=realtime_sent,
            deferred_free=deferred_free,
            skipped=skipped,
            alert_type=alert.alert_type,
        )

    async def process_record(self, record: IncomingKafkaRecord) -> MessageProcessOutcome:
        """Parse and handle one Kafka record from ticks, disclosures, or subscriptions."""
        WORKER_LAST_MESSAGE_TIMESTAMP.set(datetime.now(tz=UTC).timestamp())
        try:
            raw_obj = json.loads(record.value.decode("utf-8"))
            if not isinstance(raw_obj, dict):
                raise ValueError("Kafka payload must be a JSON object")
        except Exception as exc:
            logger.warning(
                "worker.kafka_invalid_json",
                topic=record.topic,
                offset=record.offset,
                error=str(exc),
            )
            WORKER_KAFKA_MESSAGES_TOTAL.labels(topic=record.topic, outcome="invalid").inc()
            return MessageProcessOutcome(topic=record.topic, status="invalid")

        if record.topic == self._settings.kafka_topic_ticks:
            try:
                tick = TickPayload.model_validate(raw_obj)
            except ValidationError as exc:
                logger.warning("worker.invalid_tick_payload", error=str(exc))
                WORKER_KAFKA_MESSAGES_TOTAL.labels(topic=record.topic, outcome="invalid").inc()
                return MessageProcessOutcome(topic=record.topic, status="invalid")

            tick = tick.model_copy(update={"ticker": normalize_ticker_symbol(tick.ticker)})
            alert = self._rules.evaluate_tick(tick)
            WORKER_KAFKA_MESSAGES_TOTAL.labels(topic=record.topic, outcome="ok").inc()
            if alert is None:
                return MessageProcessOutcome(topic=record.topic, status="no_alert")
            return await self._fan_out_alert(alert)

        if record.topic == self._settings.kafka_topic_disclosures:
            try:
                disc = DisclosurePayload.model_validate(raw_obj)
            except ValidationError as exc:
                logger.warning("worker.invalid_disclosure_payload", error=str(exc))
                WORKER_KAFKA_MESSAGES_TOTAL.labels(topic=record.topic, outcome="invalid").inc()
                return MessageProcessOutcome(topic=record.topic, status="invalid")

            disc = disc.model_copy(update={"ticker": normalize_ticker_symbol(disc.ticker)})
            alert = self._rules.evaluate_disclosure(disc)
            if alert.category == "DIVIDEND":
                score_row = await self._repo.get_ticker_score(disc.ticker)
                alert = self._rules.enrich_dividend_alert(alert, score_row)
            WORKER_KAFKA_MESSAGES_TOTAL.labels(topic=record.topic, outcome="ok").inc()
            return await self._fan_out_alert(alert)

        if record.topic == self._settings.kafka_topic_subscriptions:
            try:
                sub = SubscriptionUpdatedPayload.model_validate(raw_obj)
            except ValidationError as exc:
                logger.warning("worker.invalid_subscription_payload", error=str(exc))
                WORKER_KAFKA_MESSAGES_TOTAL.labels(topic=record.topic, outcome="invalid").inc()
                return MessageProcessOutcome(topic=record.topic, status="invalid")

            WORKER_KAFKA_MESSAGES_TOTAL.labels(topic=record.topic, outcome="ok").inc()
            if sub.plan_tier != "PRO":
                return MessageProcessOutcome(topic=record.topic, status="no_alert")

            user = await self._repo.get_user_by_id(sub.user_id)
            chat_id = sub.telegram_chat_id or (
                int(user["telegram_chat_id"])
                if user is not None and user.get("telegram_chat_id") is not None
                else None
            )
            if chat_id is None:
                return MessageProcessOutcome(topic=record.topic, status="no_alert")

            lang: Literal["en", "id"] = (
                "id"
                if user is not None and str(user.get("preferred_lang") or "en").lower() == "id"
                else "en"
            )
            welcome = format_subscription_welcome(sub, lang=lang)
            await self._sender.send_message(chat_id, welcome)
            WORKER_ALERTS_DISPATCHED_TOTAL.labels(
                alert_type="SUBSCRIPTION_WELCOME",
                severity="INFO",
            ).inc()
            return MessageProcessOutcome(
                topic=record.topic,
                status="processed",
                realtime_sent=1,
                alert_type="SUBSCRIPTION_WELCOME",
            )

        WORKER_KAFKA_MESSAGES_TOTAL.labels(topic=record.topic, outcome="ignored").inc()
        return MessageProcessOutcome(topic=record.topic, status="no_alert")

    async def flush_free_eod_digests(self) -> int:
        """Send buffered daily EOD summary messages to FREE-tier subscribers."""
        digests = self._rules.drain_free_eod_digests()
        for chat_id, text in digests:
            await self._sender.send_message(chat_id, text)
        return len(digests)


class _AioKafkaAuditPublisher:
    """Publishes alert dispatch audit envelopes to ``alerts.dispatch``."""

    def __init__(self, producer: AIOKafkaProducer, topic: str) -> None:
        self._producer = producer
        self._topic = topic

    async def publish_alert(self, *, key: bytes, value: bytes) -> None:
        await self._producer.send_and_wait(self._topic, key=key, value=value)


class KafkaAlertConsumer:
    """Manages async ``AIOKafkaConsumer`` + optional ``alerts.dispatch`` producer lifecycle."""

    def __init__(
        self,
        *,
        settings: WorkerSettings,
        processor: WorkerEventProcessor,
        lag_sample_interval_seconds: float = 15.0,
    ) -> None:
        self._settings = settings
        self._processor = processor
        self._lag_sample_interval_seconds = max(lag_sample_interval_seconds, 0.5)
        self._consumer: AIOKafkaConsumer | None = None
        self._audit_producer: AIOKafkaProducer | None = None
        self._tracked_partitions: set[tuple[str, int]] = set()

    def _kafka_common_kwargs(self) -> dict[str, Any]:
        protocol = self._settings.kafka_security_protocol.strip().upper() or "PLAINTEXT"
        kwargs: dict[str, Any] = {
            "bootstrap_servers": self._settings.kafka_bootstrap_servers,
            "security_protocol": protocol,
        }
        if protocol == "SSL":
            kwargs["ssl_context"] = build_kafka_ssl_context(
                ca_source=self._settings.kafka_ssl_ca,
                cert_source=self._settings.kafka_ssl_cert,
                key_source=self._settings.kafka_ssl_key,
            )
        return kwargs

    async def start(self) -> None:
        common = self._kafka_common_kwargs()
        self._consumer = AIOKafkaConsumer(
            *self._settings.subscribed_topics(),
            group_id=self._settings.kafka_consumer_group,
            enable_auto_commit=True,
            auto_offset_reset="latest",
            **common,
        )
        await self._consumer.start()
        if self._settings.kafka_publish_alert_audit:
            self._audit_producer = AIOKafkaProducer(**common)
            await self._audit_producer.start()
            self._processor._audit = _AioKafkaAuditPublisher(
                self._audit_producer,
                self._settings.kafka_topic_alerts,
            )
        WORKER_KAFKA_CONNECTED.set(1)
        logger.info(
            "worker.kafka_consumer_started",
            bootstrap_servers=self._settings.kafka_bootstrap_servers,
            group_id=self._settings.kafka_consumer_group,
            topics=list(self._settings.subscribed_topics()),
        )

    async def stop(self) -> None:
        WORKER_KAFKA_CONNECTED.set(0)
        WORKER_KAFKA_CONSUMER_LAG_TOTAL.set(0)
        for topic, partition in self._tracked_partitions:
            WORKER_KAFKA_CONSUMER_LAG.labels(topic=topic, partition=str(partition)).set(0)
        self._tracked_partitions.clear()
        self._processor._audit = None
        if self._consumer is not None:
            consumer = self._consumer
            self._consumer = None
            with contextlib.suppress(Exception):
                await consumer.stop()
        if self._audit_producer is not None:
            producer = self._audit_producer
            self._audit_producer = None
            with contextlib.suppress(Exception):
                await producer.stop()
        logger.info("worker.kafka_consumer_stopped")

    async def refresh_consumer_lag(self) -> dict[tuple[str, int], int]:
        """Sample Kafka end offsets vs consumer position for all assigned partitions."""
        if self._consumer is None:
            return {}
        assigned = sorted(
            self._consumer.assignment(),
            key=lambda tp: (str(tp.topic), int(tp.partition)),
        )
        current_keys: set[tuple[str, int]] = set()
        if not assigned:
            for stale_topic, stale_part in self._tracked_partitions:
                WORKER_KAFKA_CONSUMER_LAG.labels(topic=stale_topic, partition=str(stale_part)).set(
                    0
                )
            self._tracked_partitions.clear()
            WORKER_KAFKA_CONSUMER_LAG_TOTAL.set(0)
            return {}

        end_offsets = await self._consumer.end_offsets(assigned)
        lags: dict[tuple[str, int], int] = {}
        total_lag = 0
        for tp in assigned:
            topic = str(tp.topic)
            part = int(tp.partition)
            key = (topic, part)
            current_keys.add(key)
            end_offset = int(end_offsets.get(tp, 0))
            position = int(await self._consumer.position(tp))
            lag = max(0, end_offset - position)
            lags[key] = lag
            total_lag += lag
            WORKER_KAFKA_CONSUMER_LAG.labels(topic=topic, partition=str(part)).set(lag)
            WORKER_KAFKA_HIGHWATER_OFFSET.labels(topic=topic, partition=str(part)).set(end_offset)

        for stale_topic, stale_part in self._tracked_partitions - current_keys:
            WORKER_KAFKA_CONSUMER_LAG.labels(topic=stale_topic, partition=str(stale_part)).set(0)
        self._tracked_partitions = current_keys
        WORKER_KAFKA_CONSUMER_LAG_TOTAL.set(total_lag)
        return lags

    async def _iter_records(self) -> AsyncIterator[IncomingKafkaRecord]:
        if self._consumer is None:
            raise RuntimeError("KafkaAlertConsumer must be started before consuming")
        async for msg in self._consumer:
            if msg.value is None:
                continue
            yield IncomingKafkaRecord(
                topic=str(msg.topic),
                key=msg.key,
                value=bytes(msg.value),
                partition=int(msg.partition),
                offset=int(msg.offset),
            )

    async def run_until_stopped(self, stop_event: asyncio.Event) -> None:
        """Consume Kafka events continuously until ``stop_event`` is triggered."""
        if self._consumer is None:
            raise RuntimeError("KafkaAlertConsumer must be started before running")
        last_lag_sample = 0.0
        while not stop_event.is_set():
            now_mono = time.monotonic()
            if now_mono - last_lag_sample >= self._lag_sample_interval_seconds:
                try:
                    await self.refresh_consumer_lag()
                except Exception as exc:
                    logger.warning(
                        "worker.kafka_lag_sample_error",
                        error_type=type(exc).__name__,
                        error=str(exc),
                    )
                last_lag_sample = now_mono

            batches = await self._consumer.getmany(timeout_ms=1000, max_records=50)
            for _tp, messages in batches.items():
                for msg in messages:
                    if stop_event.is_set():
                        return
                    if msg.value is None:
                        continue
                    record = IncomingKafkaRecord(
                        topic=str(msg.topic),
                        key=msg.key,
                        value=bytes(msg.value),
                        partition=int(msg.partition),
                        offset=int(msg.offset),
                    )
                    try:
                        await self._processor.process_record(record)
                    except Exception:
                        logger.exception(
                            "worker.record_processing_error",
                            topic=record.topic,
                            offset=record.offset,
                        )
