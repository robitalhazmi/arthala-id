"""24/7 Historical IDX OHLCV tick & disclosure Kafka Replay Producer (Task 3.3).

Implements Section 5.1(4) of ``docs/Implementation_Plan.md`` and ``docs/Task.md`` §3.3:
- Streams real historical IDX OHLCV bars and disclosure payloads into Aiven Kafka (or local
  Redpanda) topics ``idx.ticks.raw`` and ``idx.disclosures.raw`` at configurable replay speed
  (events/second), keyed strictly by normalized IDX ``ticker`` to preserve per-ticker ordering.
- Supports both local PEM file paths (``kafka-ssl/ca.pem``) and inline PEM strings (from
  GitHub Actions Secrets) for Aiven mTLS ``SSL`` authentication.
- Reads historical records from S3/B2/R2 Lakehouse Parquet, local ``dbt-duckdb`` catalogs, or
  deterministic offline fixtures (``--source auto|s3|duckdb|fixtures``).
- Enforces localhost broker guardrails under ``--env local`` and logs replay heartbeats to
  Neon ``pipeline_runs`` (``pipeline_name='kafka_replay_producer'``) for ``/status`` visibility.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import binascii
import contextlib
import io
import math
import os
import signal
import ssl
import tempfile
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal, Protocol

import boto3
import duckdb
import pandas as pd
import structlog
from aiokafka import AIOKafkaProducer
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
from dotenv import dotenv_values
from prometheus_client import Counter
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from pipelines.ingestion.contracts import R2StorageSettings
from pipelines.ingestion.fixtures import build_fixture_disclosures, build_fixture_ohlcv
from pipelines.ingestion.idx_collector import compute_filing_hash
from pipelines.ingestion.market_collector import DEFAULT_IDX_TICKERS, normalize_idx_ticker
from pipelines.ingestion.runner import PipelineRunStoreProtocol, PostgresPipelineRunStore
from pipelines.ingestion.sync_neon import assert_local_postgres_url

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

PIPELINE_NAME_KAFKA_REPLAY = "kafka_replay_producer"
DEFAULT_REPLAY_TICKERS = ("BBCA", "BBRI", "ASII", "TLKM")
DEFAULT_REPLAY_SPEED = 10.0

KAFKA_REPLAY_EVENTS_TOTAL = Counter(
    "kafka_replay_events_published_total",
    "Total historical IDX events published by the Kafka Replay Producer",
    labelnames=("topic", "event_type"),
)


class ReplaySettings(BaseSettings):
    """Environment-driven settings for the Historical IDX Kafka Replay Producer."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = Field(default="local", alias="APP_ENV")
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
    kafka_topic_ticks: str = Field(default="idx.ticks.raw", alias="KAFKA_TOPIC_TICKS")
    kafka_topic_disclosures: str = Field(
        default="idx.disclosures.raw",
        alias="KAFKA_TOPIC_DISCLOSURES",
    )

    database_url: str = Field(
        default="postgresql://arthala:password@localhost:5432/arthala",
        alias="DATABASE_URL",
    )
    database_url_unpooled: str = Field(default="", alias="DATABASE_URL_UNPOOLED")
    dbt_duckdb_path: str = Field(default="", alias="DBT_DUCKDB_PATH")
    r2_endpoint_url: str = Field(default="http://localhost:9000", alias="R2_ENDPOINT_URL")
    r2_access_key_id: str = Field(default="arthala", alias="R2_ACCESS_KEY_ID")
    r2_secret_access_key: str = Field(default="password", alias="R2_SECRET_ACCESS_KEY")
    r2_bucket: str = Field(default="arthala-lakehouse", alias="R2_BUCKET")
    r2_region: str = Field(default="auto", alias="R2_REGION")

    def resolved_postgres_url(self) -> str:
        """Prefer direct/unpooled Postgres URL for batch pipeline_runs writes."""
        direct = self.database_url_unpooled.strip()
        return direct if direct else self.database_url.strip()

    def to_r2_storage_settings(self) -> R2StorageSettings:
        """Build ``R2StorageSettings`` for Lakehouse Parquet reads."""
        return R2StorageSettings(
            R2_ENDPOINT_URL=self.r2_endpoint_url,
            R2_ACCESS_KEY_ID=self.r2_access_key_id,
            R2_SECRET_ACCESS_KEY=self.r2_secret_access_key,
            R2_BUCKET=self.r2_bucket,
            R2_REGION=self.r2_region,
        )


class IdxTickEvent(BaseModel):
    """Streaming OHLCV tick event published to ``idx.ticks.raw``."""

    event_id: str
    event_type: Literal["idx.tick"] = "idx.tick"
    replay_run_id: str
    ticker: str
    trade_date: str
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    prev_close_price: float | None = None
    daily_change_pct: float = 0.0
    volume: int
    avg_volume_20d: float | None = None
    volume_ratio: float | None = None
    is_anomaly_candidate: bool = False
    source: str = "replay"
    replayed_at_utc: str


class IdxDisclosureEvent(BaseModel):
    """Streaming corporate disclosure event published to ``idx.disclosures.raw``."""

    event_id: str
    event_type: Literal["idx.disclosure"] = "idx.disclosure"
    replay_run_id: str
    disclosure_id: str
    ticker: str
    published_at: str
    title: str
    category: str
    attachment_url: str | None = None
    filing_hash: str
    source: str = "replay"
    replayed_at_utc: str


@dataclass(frozen=True, slots=True)
class ReplayInputBundle:
    """Historical OHLCV & disclosure DataFrames loaded for Kafka replay."""

    ohlcv_df: pd.DataFrame
    disclosures_df: pd.DataFrame
    source_name: str


@dataclass(frozen=True, slots=True)
class QueuedKafkaMessage:
    """Single serialized Kafka envelope paired with target topic & partition key."""

    topic: str
    key: str
    event_type: Literal["idx.tick", "idx.disclosure"]
    event_sort_date: str
    payload: IdxTickEvent | IdxDisclosureEvent


class ReplayRunSummary(BaseModel):
    """Structured audit summary emitted after a Kafka replay run finishes."""

    run_id: str
    status: Literal["SUCCESS", "DRY_RUN", "FAILED"]
    source_name: str
    tickers: list[str]
    speed_events_per_sec: float
    loops_completed: int
    ticks_published: int
    disclosures_published: int
    total_events_published: int
    anomaly_candidates_published: int
    watermark_value: str | None = None
    dry_run: bool = False


class AsyncKafkaTransportProtocol(Protocol):
    """Async Kafka producer transport interface for live Aiven/Redpanda and offline mocks."""

    async def start(self) -> None: ...

    async def send_and_wait(self, topic: str, *, key: bytes, value: bytes) -> Any: ...

    async def stop(self) -> None: ...


class ReplaySourceReaderProtocol(Protocol):
    """Protocol for loading historical IDX ticks and disclosures for replay."""

    def load_replay_inputs(self, tickers: Sequence[str]) -> ReplayInputBundle: ...


class S3ListGetProtocol(Protocol):
    """Minimal S3 client protocol for listing and reading Parquet partitions."""

    def list_objects_v2(self, *, Bucket: str, Prefix: str) -> dict[str, Any]: ...  # noqa: N803

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]: ...  # noqa: N803


def assert_local_kafka_bootstrap(bootstrap_servers: str) -> None:
    """Abort immediately if ``--env local`` points to a non-localhost Kafka broker."""
    hosts = [entry.strip().lower() for entry in bootstrap_servers.split(",") if entry.strip()]
    if not hosts:
        raise RuntimeError("KAFKA_BOOTSTRAP_SERVERS is empty")
    for entry in hosts:
        host = entry.rsplit(":", 1)[0] if ":" in entry else entry
        if host not in {"localhost", "127.0.0.1", "redpanda", "kafka"}:
            raise RuntimeError(
                f"Refusing to run '--env local' against non-local Kafka broker: {bootstrap_servers}"
            )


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

    # Load client mTLS certificate chain from short-lived 0o600 temp files, then delete immediately.
    with tempfile.TemporaryDirectory() as tmp_dir:
        cert_file = Path(tmp_dir) / "service.cert"
        key_file = Path(tmp_dir) / "service.key"
        cert_file.write_text(cert_pem, encoding="utf-8")
        key_file.write_text(key_pem, encoding="utf-8")
        os.chmod(cert_file, 0o600)
        os.chmod(key_file, 0o600)
        ctx.load_cert_chain(certfile=str(cert_file), keyfile=str(key_file))

    return ctx


class AioKafkaTransport:
    """Async ``aiokafka.AIOKafkaProducer`` wrapper supporting PLAINTEXT & Aiven mTLS SSL."""

    def __init__(self, settings: ReplaySettings) -> None:
        self._settings = settings
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        protocol = self._settings.kafka_security_protocol.strip().upper() or "PLAINTEXT"
        kwargs: dict[str, Any] = {
            "bootstrap_servers": self._settings.kafka_bootstrap_servers,
            "security_protocol": protocol,
            "acks": "all",
            "request_timeout_ms": 15_000,
        }
        if protocol == "SSL":
            kwargs["ssl_context"] = build_kafka_ssl_context(
                ca_source=self._settings.kafka_ssl_ca,
                cert_source=self._settings.kafka_ssl_cert,
                key_source=self._settings.kafka_ssl_key,
            )

        self._producer = AIOKafkaProducer(**kwargs)
        await self._producer.start()
        logger.info(
            "kafka_replay.producer_started",
            bootstrap_servers=self._settings.kafka_bootstrap_servers,
            security_protocol=protocol,
        )

    async def send_and_wait(self, topic: str, *, key: bytes, value: bytes) -> Any:
        if self._producer is None:
            raise RuntimeError("AioKafkaTransport must be started before sending messages")
        return await self._producer.send_and_wait(topic, value=value, key=key)

    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None
            logger.info("kafka_replay.producer_stopped")


class FixtureReplaySourceReader:
    """Deterministic multi-day IDX OHLCV & disclosure reader for offline sandboxes & demos."""

    def __init__(self, *, as_of_date: date | None = None, days: int = 10) -> None:
        self._as_of_date = as_of_date or date(2026, 11, 28)
        self._days = max(2, days)

    def load_replay_inputs(self, tickers: Sequence[str]) -> ReplayInputBundle:
        norm = [normalize_idx_ticker(t) for t in tickers if normalize_idx_ticker(t)]
        target_tickers = norm or list(DEFAULT_REPLAY_TICKERS)
        ohlcv = build_fixture_ohlcv(
            target_tickers,
            as_of_date=self._as_of_date,
            days=self._days,
        )
        disclosures = build_fixture_disclosures(
            target_tickers,
            as_of_date=self._as_of_date,
        )
        return ReplayInputBundle(
            ohlcv_df=ohlcv,
            disclosures_df=disclosures,
            source_name="fixtures",
        )


class DuckDBReplaySourceReader:
    """Reads historical OHLCV & disclosures from a local ``dbt-duckdb`` catalog."""

    def __init__(self, duckdb_path: Path) -> None:
        self._duckdb_path = duckdb_path

    def load_replay_inputs(self, tickers: Sequence[str]) -> ReplayInputBundle:
        if not self._duckdb_path.exists():
            raise FileNotFoundError(f"DuckDB catalog not found at {self._duckdb_path}")
        norm = {normalize_idx_ticker(t) for t in tickers if normalize_idx_ticker(t)}
        with duckdb.connect(str(self._duckdb_path), read_only=True) as con:
            ohlcv_df = con.execute("SELECT * FROM fct_daily_prices").df()
            try:
                disc_df = con.execute("SELECT * FROM stg_idx_disclosures").df()
            except duckdb.CatalogException:
                disc_df = pd.DataFrame()

        if norm and not ohlcv_df.empty and "ticker" in ohlcv_df.columns:
            ohlcv_df = ohlcv_df[ohlcv_df["ticker"].astype(str).str.upper().isin(norm)].copy()
        if norm and not disc_df.empty and "ticker" in disc_df.columns:
            disc_df = disc_df[disc_df["ticker"].astype(str).str.upper().isin(norm)].copy()

        return ReplayInputBundle(
            ohlcv_df=ohlcv_df.reset_index(drop=True),
            disclosures_df=disc_df.reset_index(drop=True),
            source_name="duckdb",
        )


class S3ReplaySourceReader:
    """Reads Silver OHLCV & Bronze disclosure Parquet partitions from S3/B2/R2/MinIO."""

    def __init__(
        self,
        settings: R2StorageSettings,
        *,
        s3_client: S3ListGetProtocol | None = None,
    ) -> None:
        self._settings = settings
        self._s3_client = s3_client

    def _get_client(self) -> S3ListGetProtocol:
        if self._s3_client is None:
            cfg = BotoConfig(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                connect_timeout=4,
                read_timeout=8,
                retries={"max_attempts": 2, "mode": "standard"},
            )
            client: S3ListGetProtocol = boto3.client(
                "s3",
                endpoint_url=self._settings.r2_endpoint_url,
                aws_access_key_id=self._settings.r2_access_key_id,
                aws_secret_access_key=self._settings.r2_secret_access_key,
                region_name=self._settings.r2_region,
                config=cfg,
            )
            self._s3_client = client
        return self._s3_client

    def _list_parquet_keys(self, prefix: str) -> list[str]:
        try:
            resp = self._get_client().list_objects_v2(
                Bucket=self._settings.r2_bucket,
                Prefix=prefix,
            )
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in {"NoSuchBucket", "NoSuchKey", "404"}:
                return []
            raise
        contents = resp.get("Contents", [])
        return sorted(
            str(item["Key"])
            for item in contents
            if isinstance(item, dict) and str(item.get("Key", "")).endswith(".parquet")
        )

    def _read_recent_prefix(self, prefix: str, *, max_files: int = 12) -> pd.DataFrame:
        keys = self._list_parquet_keys(prefix)
        if not keys:
            return pd.DataFrame()
        frames: list[pd.DataFrame] = []
        client = self._get_client()
        for key in keys[-max_files:]:
            obj = client.get_object(Bucket=self._settings.r2_bucket, Key=key)
            frames.append(pd.read_parquet(io.BytesIO(obj["Body"].read()), engine="pyarrow"))
        return pd.concat(frames, ignore_index=True)

    def load_replay_inputs(self, tickers: Sequence[str]) -> ReplayInputBundle:
        norm = {normalize_idx_ticker(t) for t in tickers if normalize_idx_ticker(t)}
        ohlcv_df = self._read_recent_prefix("silver/fct_daily_prices/", max_files=12)
        if ohlcv_df.empty:
            ohlcv_df = self._read_recent_prefix("bronze/idx_ohlcv/", max_files=12)
        disc_df = self._read_recent_prefix("bronze/idx_disclosures_raw/", max_files=12)

        if norm and not ohlcv_df.empty and "ticker" in ohlcv_df.columns:
            ohlcv_df = ohlcv_df[ohlcv_df["ticker"].astype(str).str.upper().isin(norm)].copy()
        if norm and not disc_df.empty and "ticker" in disc_df.columns:
            disc_df = disc_df[disc_df["ticker"].astype(str).str.upper().isin(norm)].copy()

        if ohlcv_df.empty and disc_df.empty:
            raise FileNotFoundError(
                f"No replay OHLCV or disclosure Parquet found in s3://{self._settings.r2_bucket}"
            )
        return ReplayInputBundle(
            ohlcv_df=ohlcv_df.reset_index(drop=True),
            disclosures_df=disc_df.reset_index(drop=True),
            source_name="s3",
        )


def _resolve_duckdb_path(
    settings: ReplaySettings,
    env_mode: Literal["local", "prod"],
) -> Path | None:
    candidates: list[Path] = []
    if settings.dbt_duckdb_path.strip():
        raw_p = Path(settings.dbt_duckdb_path.strip())
        candidates.append(raw_p)
        if not raw_p.is_absolute():
            candidates.append(Path("pipelines/dbt") / raw_p)
    default_name = f"arthala_{env_mode}.duckdb"
    candidates.extend([Path("pipelines/dbt") / default_name, Path(default_name)])
    for cand in candidates:
        if cand.exists():
            return cand
    return None


def resolve_replay_inputs(
    settings: ReplaySettings,
    *,
    tickers: Sequence[str],
    env_mode: Literal["local", "prod"],
    source_mode: Literal["auto", "s3", "duckdb", "fixtures"] = "auto",
) -> ReplayInputBundle:
    """Load historical OHLCV + disclosure bundle according to ``source_mode``."""
    if source_mode == "fixtures":
        return FixtureReplaySourceReader().load_replay_inputs(tickers)
    if source_mode == "s3":
        return S3ReplaySourceReader(settings.to_r2_storage_settings()).load_replay_inputs(tickers)
    if source_mode == "duckdb":
        path = _resolve_duckdb_path(settings, env_mode) or (
            Path("pipelines/dbt") / f"arthala_{env_mode}.duckdb"
        )
        return DuckDBReplaySourceReader(path).load_replay_inputs(tickers)

    # Auto mode: try DuckDB locally first -> S3 Lakehouse -> deterministic offline fixtures.
    duckdb_path = _resolve_duckdb_path(settings, env_mode)
    if duckdb_path is not None:
        try:
            bundle = DuckDBReplaySourceReader(duckdb_path).load_replay_inputs(tickers)
            if not bundle.ohlcv_df.empty or not bundle.disclosures_df.empty:
                return bundle
        except Exception as exc:
            logger.debug("kafka_replay.duckdb_source_unavailable", error=str(exc))

    try:
        return S3ReplaySourceReader(settings.to_r2_storage_settings()).load_replay_inputs(tickers)
    except Exception as exc:
        logger.warning("kafka_replay.s3_source_unavailable_falling_back_fixtures", error=str(exc))
        return FixtureReplaySourceReader().load_replay_inputs(tickers)


def _to_iso_date(val: Any) -> str | None:
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return None
    if isinstance(val, datetime):
        return val.date().isoformat()
    if isinstance(val, date):
        return val.isoformat()
    if isinstance(val, pd.Timestamp):
        return val.date().isoformat()
    raw = str(val).strip()
    return raw[:10] if len(raw) >= 10 else None


def build_replay_events(
    bundle: ReplayInputBundle,
    *,
    tickers: Sequence[str],
    replay_run_id: str,
    ticks_topic: str = "idx.ticks.raw",
    disclosures_topic: str = "idx.disclosures.raw",
    inject_demo_anomaly: bool = False,
    max_events: int | None = None,
) -> list[QueuedKafkaMessage]:
    """Convert historical OHLCV & disclosure frames into chronologically ordered Kafka events."""
    norm_tickers = [normalize_idx_ticker(t) for t in tickers if normalize_idx_ticker(t)]
    ticker_filter = set(norm_tickers)
    now_iso = datetime.now(tz=UTC).isoformat()

    messages: list[QueuedKafkaMessage] = []
    last_tick_by_ticker: dict[str, IdxTickEvent] = {}

    if not bundle.ohlcv_df.empty and "ticker" in bundle.ohlcv_df.columns:
        df = bundle.ohlcv_df.copy()
        df["_tkr"] = df["ticker"].astype(str).map(normalize_idx_ticker)
        df["_dt"] = df["trade_date"].map(_to_iso_date)
        df = df[df["_dt"].notna()].copy()
        if ticker_filter:
            df = df[df["_tkr"].isin(ticker_filter)].copy()
        df = df.sort_values(by=["_tkr", "_dt"]).reset_index(drop=True)

        for tkr, grp in df.groupby("_tkr", sort=True):
            tkr_str = str(tkr)
            prev_close: float | None = None
            volumes_window: list[int] = []

            for rec in grp.to_dict(orient="records"):
                trade_dt = str(rec["_dt"])
                close_p = float(rec["close_price"])
                open_p = float(rec.get("open_price") or close_p)
                high_p = float(rec.get("high_price") or max(open_p, close_p))
                low_p = float(rec.get("low_price") or min(open_p, close_p))
                vol = max(0, int(float(rec.get("volume") or 0)))

                raw_prev = rec.get("prev_close_price")
                effective_prev = (
                    float(raw_prev)
                    if raw_prev is not None and pd.notna(raw_prev) and float(raw_prev) > 0.0
                    else prev_close
                )

                raw_chg = rec.get("daily_change_pct")
                if raw_chg is not None and pd.notna(raw_chg):
                    chg_pct = round(float(raw_chg), 4)
                elif effective_prev is not None and effective_prev > 0.0:
                    chg_pct = round(((close_p - effective_prev) / effective_prev) * 100.0, 4)
                else:
                    chg_pct = 0.0

                avg_vol = (
                    round(sum(volumes_window[-20:]) / len(volumes_window[-20:]), 2)
                    if volumes_window
                    else None
                )
                vol_ratio = (
                    round(vol / avg_vol, 4) if (avg_vol is not None and avg_vol > 0.0) else None
                )
                is_anom = bool(abs(chg_pct) >= 5.0 or (vol_ratio is not None and vol_ratio >= 2.5))

                ev = IdxTickEvent(
                    event_id=f"tick-{tkr_str}-{trade_dt}-{uuid.uuid4().hex[:8]}",
                    replay_run_id=replay_run_id,
                    ticker=tkr_str,
                    trade_date=trade_dt,
                    open_price=round(open_p, 2),
                    high_price=round(high_p, 2),
                    low_price=round(low_p, 2),
                    close_price=round(close_p, 2),
                    prev_close_price=round(effective_prev, 2)
                    if effective_prev is not None
                    else None,
                    daily_change_pct=chg_pct,
                    volume=vol,
                    avg_volume_20d=avg_vol,
                    volume_ratio=vol_ratio,
                    is_anomaly_candidate=is_anom,
                    source=str(rec.get("source") or bundle.source_name),
                    replayed_at_utc=now_iso,
                )
                messages.append(
                    QueuedKafkaMessage(
                        topic=ticks_topic,
                        key=tkr_str,
                        event_type="idx.tick",
                        event_sort_date=trade_dt,
                        payload=ev,
                    )
                )
                last_tick_by_ticker[tkr_str] = ev
                prev_close = close_p
                volumes_window.append(vol)

    if not bundle.disclosures_df.empty and "ticker" in bundle.disclosures_df.columns:
        ddf = bundle.disclosures_df.copy()
        ddf["_tkr"] = ddf["ticker"].astype(str).map(normalize_idx_ticker)
        if ticker_filter:
            ddf = ddf[ddf["_tkr"].isin(ticker_filter)].copy()

        for rec in ddf.to_dict(orient="records"):
            tkr_str = str(rec["_tkr"])
            pub_raw = str(rec.get("published_at") or now_iso)
            sort_dt = _to_iso_date(pub_raw) or datetime.now(tz=UTC).date().isoformat()
            disc_id = str(rec.get("disclosure_id") or f"IDX-{sort_dt}-{tkr_str}")
            title = str(rec.get("title") or f"Keterbukaan Informasi {tkr_str}")
            f_hash = str(
                rec.get("filing_hash") or compute_filing_hash(disc_id, tkr_str, pub_raw, title)
            )
            raw_url = rec.get("attachment_url")
            att_url = str(raw_url) if raw_url is not None and pd.notna(raw_url) else None

            disc_ev = IdxDisclosureEvent(
                event_id=f"disc-{disc_id}-{uuid.uuid4().hex[:8]}",
                replay_run_id=replay_run_id,
                disclosure_id=disc_id,
                ticker=tkr_str,
                published_at=pub_raw,
                title=title,
                category=str(rec.get("category") or "GENERAL"),
                attachment_url=att_url,
                filing_hash=f_hash,
                source=str(rec.get("source") or bundle.source_name),
                replayed_at_utc=now_iso,
            )
            messages.append(
                QueuedKafkaMessage(
                    topic=disclosures_topic,
                    key=tkr_str,
                    event_type="idx.disclosure",
                    event_sort_date=sort_dt,
                    payload=disc_ev,
                )
            )

    # Interleave ticks & disclosures chronologically; ticks precede same-day disclosures.
    messages.sort(key=lambda m: (m.event_sort_date, 0 if m.event_type == "idx.tick" else 1, m.key))

    if inject_demo_anomaly:
        demo_ticker = (
            norm_tickers[0] if norm_tickers else (next(iter(last_tick_by_ticker.keys()), "BBCA"))
        )
        base_tick = last_tick_by_ticker.get(demo_ticker)
        demo_date = (
            base_tick.trade_date
            if base_tick is not None
            else datetime.now(tz=UTC).date().isoformat()
        )
        prev_p = base_tick.close_price if base_tick is not None else 9850.0
        spike_p = round(prev_p * 1.068, 2)
        avg_v = float(base_tick.volume if base_tick is not None else 50_000_000)
        spike_v = round(avg_v * 4.2)

        spike_tick = IdxTickEvent(
            event_id=f"demo-tick-{demo_ticker}-{uuid.uuid4().hex[:8]}",
            replay_run_id=replay_run_id,
            ticker=demo_ticker,
            trade_date=demo_date,
            open_price=prev_p,
            high_price=round(spike_p * 1.01, 2),
            low_price=prev_p,
            close_price=spike_p,
            prev_close_price=prev_p,
            daily_change_pct=6.8,
            volume=spike_v,
            avg_volume_20d=avg_v,
            volume_ratio=4.2,
            is_anomaly_candidate=True,
            source="replay_demo_anomaly",
            replayed_at_utc=now_iso,
        )
        demo_disc_id = f"IDX-DEMO-{demo_date.replace('-', '')}-{demo_ticker}"
        demo_title = (
            f"Keterbukaan Informasi: Rencana Pembagian Dividen Interim & Lonjakan Transaksi "
            f"{demo_ticker}"
        )
        demo_disc = IdxDisclosureEvent(
            event_id=f"demo-disc-{demo_ticker}-{uuid.uuid4().hex[:8]}",
            replay_run_id=replay_run_id,
            disclosure_id=demo_disc_id,
            ticker=demo_ticker,
            published_at=now_iso,
            title=demo_title,
            category="DIVIDEND",
            attachment_url=f"https://www.idx.co.id/StaticData/News/{demo_disc_id}.pdf",
            filing_hash=compute_filing_hash(demo_disc_id, demo_ticker, now_iso, demo_title),
            source="replay_demo_anomaly",
            replayed_at_utc=now_iso,
        )
        demo_msgs = [
            QueuedKafkaMessage(
                topic=ticks_topic,
                key=demo_ticker,
                event_type="idx.tick",
                event_sort_date=demo_date,
                payload=spike_tick,
            ),
            QueuedKafkaMessage(
                topic=disclosures_topic,
                key=demo_ticker,
                event_type="idx.disclosure",
                event_sort_date=demo_date,
                payload=demo_disc,
            ),
        ]
        if max_events is not None and max_events >= len(demo_msgs):
            messages = messages[: max_events - len(demo_msgs)] + demo_msgs
        else:
            messages.extend(demo_msgs)

    if max_events is not None and max_events > 0:
        messages = messages[:max_events]

    return messages


class HistoricalKafkaReplayProducer:
    """Async historical IDX tick & disclosure replay producer with heartbeat tracking."""

    def __init__(
        self,
        *,
        settings: ReplaySettings,
        transport: AsyncKafkaTransportProtocol | None = None,
        run_store: PipelineRunStoreProtocol | None = None,
    ) -> None:
        self._settings = settings
        self._transport = transport
        self._run_store = run_store

    async def replay(
        self,
        bundle: ReplayInputBundle,
        *,
        tickers: Sequence[str],
        speed: float = DEFAULT_REPLAY_SPEED,
        loops: int = 1,
        max_events: int | None = None,
        inject_demo_anomaly: bool = False,
        dry_run: bool = False,
        stop_event: asyncio.Event | None = None,
    ) -> ReplayRunSummary:
        """Stream historical tick & disclosure events to Kafka at ``speed`` events/sec."""
        if speed < 0.0:
            raise ValueError(f"speed must be >= 0 (0 = burst), got {speed}")
        if loops < 0:
            raise ValueError(f"loops must be >= 0 (0 = infinite 24/7 loop), got {loops}")

        norm_tickers = [normalize_idx_ticker(t) for t in tickers if normalize_idx_ticker(t)]
        run_id = (
            self._run_store.start_run(PIPELINE_NAME_KAFKA_REPLAY)
            if (self._run_store is not None and not dry_run)
            else f"replay-{uuid.uuid4().hex[:10]}"
        )

        queue = build_replay_events(
            bundle,
            tickers=norm_tickers,
            replay_run_id=run_id,
            ticks_topic=self._settings.kafka_topic_ticks,
            disclosures_topic=self._settings.kafka_topic_disclosures,
            inject_demo_anomaly=inject_demo_anomaly,
            max_events=max_events,
        )

        ticks_sent = 0
        disclosures_sent = 0
        anomalies_sent = 0
        loops_completed = 0
        latest_sort_date: str | None = None
        delay_seconds = (1.0 / speed) if speed > 0.0 else 0.0
        transport = None if dry_run else (self._transport or AioKafkaTransport(self._settings))

        try:
            if transport is not None:
                await transport.start()

            while True:
                if stop_event is not None and stop_event.is_set():
                    break
                if loops > 0 and loops_completed >= loops:
                    break

                for idx, msg in enumerate(queue):
                    if stop_event is not None and stop_event.is_set():
                        break

                    refreshed_payload = msg.payload.model_copy(
                        update={"replayed_at_utc": datetime.now(tz=UTC).isoformat()}
                    )
                    key_bytes = msg.key.encode("utf-8")
                    val_bytes = refreshed_payload.model_dump_json().encode("utf-8")

                    if transport is not None:
                        await transport.send_and_wait(msg.topic, key=key_bytes, value=val_bytes)

                    KAFKA_REPLAY_EVENTS_TOTAL.labels(
                        topic=msg.topic,
                        event_type=msg.event_type,
                    ).inc()
                    if msg.event_type == "idx.tick":
                        ticks_sent += 1
                        if isinstance(refreshed_payload, IdxTickEvent) and (
                            refreshed_payload.is_anomaly_candidate
                        ):
                            anomalies_sent += 1
                    else:
                        disclosures_sent += 1

                    latest_sort_date = msg.event_sort_date

                    if delay_seconds > 0.0 and (idx + 1 < len(queue) or loops == 0):
                        if stop_event is not None:
                            try:
                                await asyncio.wait_for(stop_event.wait(), timeout=delay_seconds)
                                break
                            except TimeoutError:
                                pass
                        else:
                            await asyncio.sleep(delay_seconds)

                loops_completed += 1
                if not queue:
                    break

            total_sent = ticks_sent + disclosures_sent
            watermark = (
                f"{latest_sort_date or datetime.now(tz=UTC).date().isoformat()}"
                f"|ticks={ticks_sent}|disclosures={disclosures_sent}"
            )
            if self._run_store is not None and not dry_run:
                self._run_store.finish_run(
                    run_id,
                    status="SUCCESS",
                    rows_processed=total_sent,
                    rows_quarantined=0,
                    watermark_value=watermark,
                )

            summary = ReplayRunSummary(
                run_id=run_id,
                status="DRY_RUN" if dry_run else "SUCCESS",
                source_name=bundle.source_name,
                tickers=norm_tickers,
                speed_events_per_sec=speed,
                loops_completed=loops_completed,
                ticks_published=ticks_sent,
                disclosures_published=disclosures_sent,
                total_events_published=total_sent,
                anomaly_candidates_published=anomalies_sent,
                watermark_value=watermark,
                dry_run=dry_run,
            )
            logger.info(
                "kafka_replay.completed",
                run_id=run_id,
                status=summary.status,
                source=bundle.source_name,
                ticks_published=ticks_sent,
                disclosures_published=disclosures_sent,
                anomaly_candidates=anomalies_sent,
                loops_completed=loops_completed,
                watermark_value=watermark,
            )
            return summary
        except Exception as exc:
            logger.error("kafka_replay.failed", run_id=run_id, error=str(exc))
            if self._run_store is not None and not dry_run:
                self._run_store.finish_run(
                    run_id,
                    status="FAILED",
                    rows_processed=ticks_sent + disclosures_sent,
                    rows_quarantined=0,
                    watermark_value=None,
                )
            raise
        finally:
            if transport is not None:
                await transport.stop()


def load_replay_settings(env_mode: Literal["local", "prod"]) -> ReplaySettings:
    """Load settings for ``local`` (``.env``) or ``prod`` (``.env.local`` + ``.env.prod``)."""
    if env_mode == "prod":
        overrides: dict[str, Any] = {}
        for candidate in (Path(".env.local"), Path(".env.prod")):
            if candidate.exists():
                for key, val in dotenv_values(candidate).items():
                    if val is not None and val != "":
                        overrides[key] = val
        if overrides:
            return ReplaySettings.model_validate(overrides)
    return ReplaySettings()


def parse_ticker_list(raw: str) -> list[str]:
    """Parse comma-separated ticker symbols into deduplicated uppercase IDX codes."""
    seen: list[str] = []
    for part in raw.split(","):
        norm = normalize_idx_ticker(part)
        if norm and norm not in seen:
            seen.append(norm)
    return seen or list(DEFAULT_IDX_TICKERS)


async def _run_cli_async(args: argparse.Namespace) -> int:
    env_mode: Literal["local", "prod"] = args.env
    source_mode: Literal["auto", "s3", "duckdb", "fixtures"] = args.source
    settings = load_replay_settings(env_mode)
    tickers = parse_ticker_list(str(args.tickers))

    if env_mode == "local":
        assert_local_kafka_bootstrap(settings.kafka_bootstrap_servers)
        if not args.skip_db and not args.dry_run:
            assert_local_postgres_url(settings.resolved_postgres_url())

    bundle = resolve_replay_inputs(
        settings,
        tickers=tickers,
        env_mode=env_mode,
        source_mode=source_mode,
    )

    run_store: PipelineRunStoreProtocol | None = None
    if not args.skip_db and not args.dry_run:
        pg_url = settings.resolved_postgres_url()
        if pg_url:
            run_store = PostgresPipelineRunStore(pg_url)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)

    producer = HistoricalKafkaReplayProducer(settings=settings, run_store=run_store)
    await producer.replay(
        bundle,
        tickers=tickers,
        speed=float(args.speed),
        loops=int(args.loops),
        max_events=int(args.max_events) if args.max_events is not None else None,
        inject_demo_anomaly=bool(args.inject_demo_anomaly),
        dry_run=bool(args.dry_run),
        stop_event=stop_event,
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for ``python -m pipelines.replay.producer``."""
    parser = argparse.ArgumentParser(
        description="Replay historical IDX OHLCV ticks & disclosures into Kafka / Redpanda."
    )
    parser.add_argument(
        "--env",
        choices=("local", "prod"),
        default="local",
        help="Target environment ('local' enforces localhost Kafka/Postgres guardrails).",
    )
    parser.add_argument(
        "--source",
        choices=("auto", "s3", "duckdb", "fixtures"),
        default="auto",
        help="Historical dataset source ('auto' tries DuckDB -> S3 -> fixtures).",
    )
    parser.add_argument(
        "--tickers",
        default=",".join(DEFAULT_REPLAY_TICKERS),
        help="Comma-separated IDX tickers to replay (default: BBCA,BBRI,ASII,TLKM).",
    )
    parser.add_argument(
        "--speed",
        type=float,
        default=DEFAULT_REPLAY_SPEED,
        help="Replay rate in events/second (0 = burst with no sleep; default: 10.0).",
    )
    parser.add_argument(
        "--loops",
        type=int,
        default=1,
        help="Number of replay passes (0 = run continuously 24/7 until SIGINT/SIGTERM).",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        help="Optional cap on events per pass.",
    )
    parser.add_argument(
        "--inject-demo-anomaly",
        action="store_true",
        help="Append a synthetic volume/price spike tick + disclosure for live alert demos.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate and serialize replay events without connecting to Kafka or Postgres.",
    )
    parser.add_argument(
        "--skip-db",
        action="store_true",
        help="Skip writing kafka_replay_producer heartbeat rows to pipeline_runs.",
    )
    args = parser.parse_args(argv)
    return asyncio.run(_run_cli_async(args))


if __name__ == "__main__":
    raise SystemExit(main())
