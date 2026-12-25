"""Offline unit & integration tests for Historical IDX Kafka Replay Producer (Task 3.3)."""

from __future__ import annotations

import asyncio
import base64
import io
import json
import ssl
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pytest
from botocore.exceptions import ClientError
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from pipelines.ingestion.contracts import R2StorageSettings
from pipelines.ingestion.fixtures import build_fixture_disclosures, build_fixture_ohlcv
from pipelines.replay.producer import (
    PIPELINE_NAME_KAFKA_REPLAY,
    DuckDBReplaySourceReader,
    FixtureReplaySourceReader,
    HistoricalKafkaReplayProducer,
    IdxDisclosureEvent,
    IdxTickEvent,
    ReplaySettings,
    S3ReplaySourceReader,
    assert_local_kafka_bootstrap,
    build_kafka_ssl_context,
    build_replay_events,
    parse_ticker_list,
)
from pipelines.replay.producer import (
    main as replay_cli_main,
)


class _FakeKafkaTransport:
    """In-memory async Kafka transport capturing published topic, key, and JSON value."""

    def __init__(self) -> None:
        self.started: bool = False
        self.stopped: bool = False
        self.published: list[tuple[str, str, dict[str, Any]]] = []

    async def start(self) -> None:
        self.started = True

    async def send_and_wait(self, topic: str, *, key: bytes, value: bytes) -> dict[str, Any]:
        payload = json.loads(value.decode("utf-8"))
        self.published.append((topic, key.decode("utf-8"), payload))
        return {"topic": topic, "offset": len(self.published) - 1}

    async def stop(self) -> None:
        self.stopped = True


class _FakeRunStore:
    """In-memory ``PipelineRunStoreProtocol`` capturing replay heartbeat records."""

    def __init__(self) -> None:
        self.runs: list[dict[str, Any]] = []

    def get_latest_watermark(self, pipeline_name: str) -> str | None:
        for rec in reversed(self.runs):
            if rec["pipeline_name"] == pipeline_name and rec.get("watermark_value"):
                return str(rec["watermark_value"])
        return None

    def start_run(self, pipeline_name: str) -> str:
        run_id = f"replay-db-{len(self.runs) + 1}"
        self.runs.append({"run_id": run_id, "pipeline_name": pipeline_name, "status": "RUNNING"})
        return run_id

    def finish_run(
        self,
        run_id: str,
        *,
        status: str,
        rows_processed: int,
        rows_quarantined: int,
        watermark_value: str | None,
    ) -> None:
        for rec in self.runs:
            if rec["run_id"] == run_id:
                rec.update(
                    {
                        "status": status,
                        "rows_processed": rows_processed,
                        "rows_quarantined": rows_quarantined,
                        "watermark_value": watermark_value,
                    }
                )
                return


class _InMemoryS3:
    """In-memory S3 mock implementing ``list_objects_v2`` and ``get_object``."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def put(self, bucket: str, key: str, body: bytes) -> None:
        self.objects[(bucket, key)] = body

    def list_objects_v2(self, *, Bucket: str, Prefix: str) -> dict[str, Any]:  # noqa: N803
        return {
            "Contents": [
                {"Key": k, "Size": len(v)}
                for (b, k), v in sorted(self.objects.items())
                if b == Bucket and k.startswith(Prefix)
            ]
        }

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:  # noqa: N803
        pair = (Bucket, Key)
        if pair not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey", "Message": Key}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[pair])}


def _generate_ephemeral_pem_pair() -> tuple[str, str]:
    """Generate a throwaway self-signed PEM cert + private key in memory (no static secrets)."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = issuer = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    now = datetime.now(tz=UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .sign(key, hashes.SHA256())
    )
    cert_pem = cert.public_bytes(serialization.Encoding.PEM).decode("utf-8")
    key_pem = key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.TraditionalOpenSSL,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("utf-8")
    return cert_pem, key_pem


def test_build_kafka_ssl_context_inline_and_file_paths(tmp_path: Path) -> None:
    """Verify Aiven mTLS SSLContext loads cleanly from both inline PEMs and local file paths."""
    cert_pem, key_pem = _generate_ephemeral_pem_pair()

    # 1. Inline PEM strings with escaped literal `\n` (as stored in single-line CI secrets)
    escaped_cert = cert_pem.replace("\n", "\\n")
    escaped_key = key_pem.replace("\n", "\\n")
    ctx_inline = build_kafka_ssl_context(
        ca_source=escaped_cert,
        cert_source=escaped_cert,
        key_source=escaped_key,
    )
    assert isinstance(ctx_inline, ssl.SSLContext)
    assert ctx_inline.verify_mode == ssl.CERT_REQUIRED

    # 2. Local PEM file paths (e.g. kafka-ssl/ca.pem)
    ca_path = tmp_path / "ca.pem"
    cert_path = tmp_path / "service.cert"
    key_path = tmp_path / "service.key"
    ca_path.write_text(cert_pem, encoding="utf-8")
    cert_path.write_text(cert_pem, encoding="utf-8")
    key_path.write_text(key_pem, encoding="utf-8")

    ctx_files = build_kafka_ssl_context(
        ca_source=str(ca_path),
        cert_source=str(cert_path),
        key_source=str(key_path),
    )
    assert isinstance(ctx_files, ssl.SSLContext)

    # 3. Single-line base64-encoded PEM & quoted \n-escaped PEM (Coolify / CI secrets)
    b64_cert = base64.b64encode(cert_pem.encode("utf-8")).decode("ascii")
    b64_key = f'"{base64.b64encode(key_pem.encode("utf-8")).decode("ascii")}"'
    ctx_b64 = build_kafka_ssl_context(
        ca_source=b64_cert,
        cert_source=f'"{escaped_cert}"',
        key_source=b64_key,
    )
    assert isinstance(ctx_b64, ssl.SSLContext)
    assert ctx_b64.verify_mode == ssl.CERT_REQUIRED

    # 4. Missing or invalid credentials raise ValueError / FileNotFoundError cleanly
    with pytest.raises(ValueError, match="KAFKA_SSL_CA"):
        build_kafka_ssl_context(ca_source="", cert_source=str(cert_path), key_source=str(key_path))

    for bad_value in ("kafka-ssl/missing.pem", "x" * 600):
        with pytest.raises(FileNotFoundError, match="base64 PEM"):
            build_kafka_ssl_context(
                ca_source=bad_value,
                cert_source=str(cert_path),
                key_source=str(key_path),
            )


def test_replay_readers_s3_duckdb_and_event_ordering(tmp_path: Path) -> None:
    """Verify S3/DuckDB/fixture readers, chronological interleaving, and demo anomaly injection."""
    tickers = parse_ticker_list("bbca.jk, BBRI, asii, BBCA")
    assert tickers == ["BBCA", "BBRI", "ASII"]

    ohlcv_df = build_fixture_ohlcv(tickers, as_of_date=date(2026, 11, 28), days=5)
    disc_df = build_fixture_disclosures(tickers, as_of_date=date(2026, 11, 28))

    # DuckDB reader
    db_path = tmp_path / "arthala_local.duckdb"
    with duckdb.connect(str(db_path)) as con:
        con.register("o_df", ohlcv_df)
        con.register("d_df", disc_df)
        con.execute("CREATE TABLE fct_daily_prices AS SELECT * FROM o_df")
        con.execute("CREATE TABLE stg_idx_disclosures AS SELECT * FROM d_df")

    duck_bundle = DuckDBReplaySourceReader(db_path).load_replay_inputs(["BBCA", "BBRI"])
    assert duck_bundle.source_name == "duckdb"
    assert set(duck_bundle.ohlcv_df["ticker"].unique()) == {"BBCA", "BBRI"}
    assert len(duck_bundle.ohlcv_df) == 10
    assert len(duck_bundle.disclosures_df) == 2

    # S3 Parquet reader
    fake_s3 = _InMemoryS3()
    o_buf = io.BytesIO()
    d_buf = io.BytesIO()
    ohlcv_df.to_parquet(o_buf, index=False, engine="pyarrow")
    disc_df.to_parquet(d_buf, index=False, engine="pyarrow")
    fake_s3.put(
        "arthala-lakehouse",
        "silver/fct_daily_prices/year=2026/month=11/data.parquet",
        o_buf.getvalue(),
    )
    fake_s3.put(
        "arthala-lakehouse",
        "bronze/idx_disclosures_raw/dt=2026-11-28/part-000.parquet",
        d_buf.getvalue(),
    )

    s3_bundle = S3ReplaySourceReader(
        R2StorageSettings(R2_BUCKET="arthala-lakehouse"),
        s3_client=fake_s3,
    ).load_replay_inputs(["BBCA", "ASII"])
    assert s3_bundle.source_name == "s3"
    assert set(s3_bundle.ohlcv_df["ticker"].unique()) == {"BBCA", "ASII"}
    assert len(s3_bundle.disclosures_df) == 2

    # Build chronologically interleaved events + demo anomaly injection
    msgs = build_replay_events(
        s3_bundle,
        tickers=["BBCA", "ASII"],
        replay_run_id="run-test-1",
        inject_demo_anomaly=True,
    )
    assert len(msgs) == 10 + 2 + 2
    assert any(isinstance(m.payload, IdxTickEvent) and m.payload.is_anomaly_candidate for m in msgs)
    assert any(
        isinstance(m.payload, IdxDisclosureEvent) and m.payload.source == "replay_demo_anomaly"
        for m in msgs
    )
    # Chronological monotonicity across non-injected prefix
    dates = [m.event_sort_date for m in msgs]
    assert dates == sorted(dates)


def test_async_kafka_replay_producer_multiloop_heartbeat_and_guardrails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify async Kafka publish, partition keys, multi-loop, heartbeat, dry-run, & local guard."""
    settings = ReplaySettings(
        APP_ENV="local",
        KAFKA_BOOTSTRAP_SERVERS="localhost:9092",
        KAFKA_SECURITY_PROTOCOL="PLAINTEXT",
    )
    bundle = FixtureReplaySourceReader(as_of_date=date(2026, 11, 28), days=3).load_replay_inputs(
        ["BBCA", "WSKT"]
    )
    transport = _FakeKafkaTransport()
    run_store = _FakeRunStore()

    producer = HistoricalKafkaReplayProducer(
        settings=settings,
        transport=transport,
        run_store=run_store,
    )

    summary = asyncio.run(
        producer.replay(
            bundle,
            tickers=["BBCA", "WSKT"],
            speed=0.0,
            loops=2,
            inject_demo_anomaly=True,
        )
    )
    assert transport.started is True
    assert transport.stopped is True
    assert summary.status == "SUCCESS"
    assert summary.loops_completed == 2
    # Per pass: 6 ticks + 2 disclosures + 2 demo anomaly events = 10 -> 2 passes = 20
    assert summary.total_events_published == 20
    assert summary.ticks_published == 14
    assert summary.disclosures_published == 6
    assert summary.anomaly_candidates_published >= 2

    # Every published message carries valid topic routing, ticker partition key, and Pydantic schema
    topics = {t for t, _k, _p in transport.published}
    assert topics == {"idx.ticks.raw", "idx.disclosures.raw"}
    for topic, key, payload in transport.published:
        assert key in {"BBCA", "WSKT"}
        assert payload["ticker"] == key
        if topic == "idx.ticks.raw":
            IdxTickEvent.model_validate(payload)
        else:
            IdxDisclosureEvent.model_validate(payload)

    # Verify Neon pipeline_runs heartbeat recorded cleanly
    assert len(run_store.runs) == 1
    assert run_store.runs[0]["pipeline_name"] == PIPELINE_NAME_KAFKA_REPLAY
    assert run_store.runs[0]["status"] == "SUCCESS"
    assert run_store.runs[0]["rows_processed"] == 20
    assert "ticks=14|disclosures=6" in str(run_store.runs[0]["watermark_value"])

    # CLI dry-run mode succeeds completely offline without broker or Postgres
    rc = replay_cli_main(
        [
            "--env",
            "local",
            "--source",
            "fixtures",
            "--tickers",
            "BBCA,BBRI,ASII,TLKM",
            "--speed",
            "0",
            "--max-events",
            "8",
            "--inject-demo-anomaly",
            "--dry-run",
        ]
    )
    assert rc == 0

    # Localhost Kafka broker guardrail blocks Aiven production endpoint under --env local
    with pytest.raises(RuntimeError, match="non-local Kafka broker"):
        assert_local_kafka_bootstrap("arthala-kafka-arthala-id.h.aivencloud.com:26713")

    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "arthala-kafka-arthala-id.h.aivencloud.com:26713")
    with pytest.raises(RuntimeError, match="non-local Kafka broker"):
        replay_cli_main(["--env", "local", "--source", "fixtures", "--dry-run"])
