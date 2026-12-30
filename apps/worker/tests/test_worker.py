"""Offline unit & integration tests for async Kafka consumer & @ArthalaIDBot (Task 3.4)."""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import ssl
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from apps.worker.worker.anomaly_rules import AlertRuleEngine, DividendSafetyAlertPayload
from apps.worker.worker.config import WorkerSettings
from apps.worker.worker.db import PostgresWorkerRepository
from apps.worker.worker.kafka_consumer import (
    WORKER_KAFKA_CONNECTED,
    WORKER_KAFKA_RECONNECTS_TOTAL,
    IncomingKafkaRecord,
    WorkerEventProcessor,
    build_kafka_ssl_context,
)
from apps.worker.worker.main import (
    configure_worker_logging,
    run_kafka_consumer_with_backoff,
)
from apps.worker.worker.telegram_bot import TelegramCommandService

PRO_USER_ID = "aaaa1111-1111-1111-1111-111111111111"
FREE_USER_ID = "bbbb2222-2222-2222-2222-222222222222"
EXPIRED_PRO_USER_ID = "cccc3333-3333-3333-3333-333333333333"
MUTED_PRO_USER_ID = "dddd4444-4444-4444-4444-444444444444"


class _FakeAlertSender:
    """Captures outgoing Telegram messages without hitting Telegram Bot API."""

    def __init__(self) -> None:
        self.sent: list[tuple[int, str]] = []

    async def send_message(self, chat_id: int, text: str) -> None:
        self.sent.append((chat_id, text))


class _FakeAuditPublisher:
    """Captures ``alerts.dispatch`` audit envelopes published by the worker."""

    def __init__(self) -> None:
        self.events: list[tuple[str, dict[str, Any]]] = []

    async def publish_alert(self, *, key: bytes, value: bytes) -> None:
        self.events.append((key.decode("utf-8"), json.loads(value.decode("utf-8"))))


class _FakeWorkerRepository:
    """In-memory async ``WorkerRepositoryProtocol`` for deterministic worker tests."""

    def __init__(self) -> None:
        now = datetime.now(tz=UTC)
        self.users: dict[str, dict[str, Any]] = {
            PRO_USER_ID: {
                "id": PRO_USER_ID,
                "email": "pro@arthala.id",
                "full_name": "Pro Investor",
                "preferred_lang": "id",
                "telegram_chat_id": 1001,
                "telegram_link_token": "tok-fresh-pro",
                "token_updated_at": now,
                "plan_tier": "PRO",
                "pro_expires_at": now + timedelta(days=30),
            },
            FREE_USER_ID: {
                "id": FREE_USER_ID,
                "email": "free@arthala.id",
                "full_name": "Free Investor",
                "preferred_lang": "en",
                "telegram_chat_id": 2002,
                "telegram_link_token": "tok-expired-free",
                "token_updated_at": now - timedelta(minutes=25),
                "plan_tier": "FREE",
                "pro_expires_at": None,
            },
            EXPIRED_PRO_USER_ID: {
                "id": EXPIRED_PRO_USER_ID,
                "email": "expired@arthala.id",
                "full_name": "Expired Pro",
                "preferred_lang": "en",
                "telegram_chat_id": 3003,
                "telegram_link_token": None,
                "token_updated_at": now,
                "plan_tier": "PRO",
                "pro_expires_at": now - timedelta(days=2),
            },
            MUTED_PRO_USER_ID: {
                "id": MUTED_PRO_USER_ID,
                "email": "muted@arthala.id",
                "full_name": "Muted Pro",
                "preferred_lang": "en",
                "telegram_chat_id": 4004,
                "telegram_link_token": None,
                "token_updated_at": now,
                "plan_tier": "PRO",
                "pro_expires_at": now + timedelta(days=20),
            },
        }
        self.tickers: dict[str, dict[str, Any]] = {
            "BBCA": {
                "ticker": "BBCA",
                "company_name": "PT Bank Central Asia Tbk",
                "sector": "Financials",
                "listing_board": "Main",
                "special_notations": [],
                "as_of_date": date(2026, 11, 28),
                "close_price": 10250.0,
                "daily_change_pct": 1.25,
                "per_ttm": 23.8,
                "pbv": 4.9,
                "roe_pct": 21.5,
                "dividend_yield_pct": 2.95,
                "altman_z_score": 7.25,
                "beneish_m_score": -2.75,
                "distress_prob": 0.041,
                "risk_tier": "SAFE",
                "shap_top3_en": [
                    {"feature": "altman_z_score", "reason": "Strong Altman Z-Score (7.25)"}
                ],
                "shap_top3_id": [
                    {"feature": "altman_z_score", "reason": "Skor Altman Z kuat (7.25)"}
                ],
                "model_version": "arthala-distress-lgbm-v3",
            },
            "WSKT": {
                "ticker": "WSKT",
                "company_name": "PT Waskita Karya (Persero) Tbk",
                "sector": "Infrastructures",
                "listing_board": "Watchlist",
                "special_notations": ["E", "L", "X"],
                "as_of_date": date(2026, 11, 28),
                "close_price": 202.0,
                "daily_change_pct": -4.72,
                "per_ttm": -1.5,
                "pbv": -0.85,
                "roe_pct": -42.5,
                "dividend_yield_pct": 0.0,
                "altman_z_score": 1.12,
                "beneish_m_score": -0.92,
                "distress_prob": 0.892,
                "risk_tier": "HIGH_RISK",
                "shap_top3_en": [
                    {"feature": "altman_z_score", "reason": "Weak Altman Z-Score (1.12)"},
                    {"feature": "accruals_ratio", "reason": "High accruals ratio (0.18)"},
                    {"feature": "short_term_debt_pressure", "reason": "Severe ST debt (14.5x)"},
                ],
                "shap_top3_id": [
                    {"feature": "altman_z_score", "reason": "Skor Altman Z rendah (1.12)"},
                    {"feature": "accruals_ratio", "reason": "Rasio akrual tinggi (0.18)"},
                    {
                        "feature": "short_term_debt_pressure",
                        "reason": "Tekanan utang jangka pendek berat (14.5x)",
                    },
                ],
                "model_version": "arthala-distress-lgbm-v3",
            },
        }
        self.watchlists: list[dict[str, Any]] = [
            {
                "user_id": PRO_USER_ID,
                "ticker": "BBCA",
                "alert_on_disclosure": True,
                "alert_on_anomaly": True,
                "alert_on_dividend": True,
                "alert_on_risk_shift": True,
            },
            {
                "user_id": PRO_USER_ID,
                "ticker": "WSKT",
                "alert_on_disclosure": True,
                "alert_on_anomaly": True,
                "alert_on_dividend": True,
                "alert_on_risk_shift": True,
            },
            {
                "user_id": FREE_USER_ID,
                "ticker": "BBCA",
                "alert_on_disclosure": True,
                "alert_on_anomaly": True,
                "alert_on_dividend": True,
                "alert_on_risk_shift": True,
            },
            {
                "user_id": EXPIRED_PRO_USER_ID,
                "ticker": "BBCA",
                "alert_on_disclosure": True,
                "alert_on_anomaly": True,
                "alert_on_dividend": True,
                "alert_on_risk_shift": True,
            },
            {
                "user_id": MUTED_PRO_USER_ID,
                "ticker": "BBCA",
                "alert_on_disclosure": True,
                "alert_on_anomaly": False,
                "alert_on_dividend": True,
                "alert_on_risk_shift": True,
            },
        ]

    async def open(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def claim_telegram_link_token(
        self,
        *,
        token: str,
        telegram_chat_id: int,
        ttl_seconds: int,
    ) -> dict[str, Any] | None:
        now = datetime.now(tz=UTC)
        for user in self.users.values():
            if user.get("telegram_link_token") == token:
                updated_at: datetime = user["token_updated_at"]
                if (now - updated_at).total_seconds() > ttl_seconds:
                    return None
                user["telegram_chat_id"] = telegram_chat_id
                user["telegram_link_token"] = None
                return dict(user)
        return None

    async def get_user_by_chat_id(self, telegram_chat_id: int) -> dict[str, Any] | None:
        for user in self.users.values():
            if user.get("telegram_chat_id") == telegram_chat_id:
                return dict(user)
        return None

    async def get_user_by_id(self, user_id: str) -> dict[str, Any] | None:
        user = self.users.get(user_id)
        return dict(user) if user is not None else None

    async def get_user_watchlist(self, user_id: str) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for wl in self.watchlists:
            if wl["user_id"] == user_id:
                t_info = self.tickers[wl["ticker"]]
                rows.append({**wl, **t_info})
        return rows

    async def get_ticker_score(self, ticker: str) -> dict[str, Any] | None:
        row = self.tickers.get(ticker)
        return dict(row) if row is not None else None

    async def get_watchers_for_ticker(self, ticker: str) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for wl in self.watchlists:
            if wl["ticker"] != ticker:
                continue
            user = self.users[wl["user_id"]]
            if user.get("telegram_chat_id") is None:
                continue
            rows.append(
                {
                    "user_id": user["id"],
                    "email": user["email"],
                    "preferred_lang": user["preferred_lang"],
                    "telegram_chat_id": user["telegram_chat_id"],
                    "plan_tier": user["plan_tier"],
                    "pro_expires_at": user["pro_expires_at"],
                    **wl,
                }
            )
        return rows

    async def get_system_status_summary(self) -> dict[str, Any]:
        return {
            "tickers_tracked": len(self.tickers),
            "latest_as_of_date": date(2026, 11, 28),
            "active_model_version": "arthala-distress-lgbm-v3",
            "drift_detected": False,
            "last_drift_check_at": datetime(2026, 11, 28, 20, 0, tzinfo=UTC),
        }


def test_telegram_commands_linking_ttl_single_use_and_freemium_score() -> None:
    """Verify /start <token> single-use + 15m TTL, /status, /watchlist, and /score tier rules."""
    settings = WorkerSettings(TELEGRAM_LINK_TOKEN_TTL_SECONDS=900)
    repo = _FakeWorkerRepository()
    cmds = TelegramCommandService(settings=settings, repo=repo)

    async def _run() -> None:
        # 1. /start without args -> help menu
        help_txt = await cmds.handle_start(chat_id=9999, args=[])
        assert "@ArthalaIDBot" in help_txt
        assert "/score <TICKER>" in help_txt

        # 2. /start with expired (>15 min) token -> rejected
        exp_txt = await cmds.handle_start(chat_id=9999, args=["tok-expired-free"])
        assert "Invalid, expired" in exp_txt

        # 3. /start with valid fresh token -> linked in Bahasa Indonesia + single-use consumed
        ok_txt = await cmds.handle_start(chat_id=5555, args=["tok-fresh-pro"])
        assert "berhasil ditautkan" in ok_txt
        assert "PRO" in ok_txt
        assert repo.users[PRO_USER_ID]["telegram_chat_id"] == 5555
        assert repo.users[PRO_USER_ID]["telegram_link_token"] is None

        # Reusing the exact same token MUST fail
        reuse_txt = await cmds.handle_start(chat_id=6666, args=["tok-fresh-pro"])
        assert "Invalid, expired" in reuse_txt

        # 4. /status for linked PRO user (ID) and unlinked chat (EN)
        st_pro = await cmds.handle_status(chat_id=5555)
        assert "pro@arthala.id" in st_pro
        assert "arthala-distress-lgbm-v3" in st_pro
        assert "STABIL" in st_pro

        st_unlinked = await cmds.handle_status(chat_id=9999)
        assert "Not linked" in st_unlinked

        # 5. /watchlist for unlinked vs linked PRO user
        wl_unlinked = await cmds.handle_watchlist(chat_id=9999)
        assert "not linked" in wl_unlinked.lower()

        wl_pro = await cmds.handle_watchlist(chat_id=5555)
        assert "BBCA" in wl_pro
        assert "WSKT" in wl_pro
        assert "PRO" in wl_pro

        # 6. /score enforces FREE (badge only) vs PRO (exact prob + Top-3 SHAP in user lang)
        score_free = await cmds.handle_score(chat_id=2002, args=["wskt.jk"])
        assert "WSKT" in score_free
        assert "[HIGH_RISK]" in score_free
        assert "Upgrade to Arthala ID Pro" in score_free
        assert "89.2%" not in score_free

        score_pro = await cmds.handle_score(chat_id=5555, args=["WSKT"])
        assert "WSKT" in score_pro
        assert "89.2%" in score_pro
        assert "Top-3 Faktor SHAP" in score_pro
        assert "Skor Altman Z rendah" in score_pro

        # Usage & unknown ticker edge cases
        assert "Usage:" in await cmds.handle_score(chat_id=5555, args=[])
        assert "tidak ditemukan" in await cmds.handle_score(chat_id=5555, args=["NOPE"])

    asyncio.run(_run())


def test_kafka_consumer_anomaly_disclosure_free_vs_pro_and_subscription_events() -> None:
    """Verify Kafka tick/disclosure routing, FREE EOD deferral vs PRO push, dedup, & sub events."""
    settings = WorkerSettings(
        WORKER_ANOMALY_PRICE_SPIKE_PCT=5.0,
        WORKER_ANOMALY_VOLUME_SPIKE_RATIO=2.5,
        WORKER_ALERT_DEDUP_TTL_SECONDS=3600,
    )
    repo = _FakeWorkerRepository()
    rules = AlertRuleEngine(
        price_spike_pct=settings.anomaly_price_spike_pct,
        volume_spike_ratio=settings.anomaly_volume_spike_ratio,
        dedup_ttl_seconds=settings.alert_dedup_ttl_seconds,
    )
    sender = _FakeAlertSender()
    audit = _FakeAuditPublisher()
    processor = WorkerEventProcessor(
        settings=settings,
        repo=repo,
        rule_engine=rules,
        sender=sender,
        audit_publisher=audit,
    )

    async def _run() -> None:
        # 1. Normal tick (below thresholds) -> no alert dispatched
        calm_tick = IncomingKafkaRecord(
            topic="idx.ticks.raw",
            key=b"BBCA",
            value=json.dumps(
                {
                    "ticker": "BBCA",
                    "trade_date": "2026-11-28",
                    "close_price": 10250.0,
                    "daily_change_pct": 0.9,
                    "volume": 55_000_000,
                    "volume_ratio": 1.1,
                    "is_anomaly_candidate": False,
                }
            ).encode("utf-8"),
        )
        calm_res = await processor.process_record(calm_tick)
        assert calm_res.status == "no_alert"
        assert len(sender.sent) == 0

        # 2. Spike tick on BBCA (+6.8%, 4.2x vol):
        #    - PRO (chat 1001, ID) -> SEND_REALTIME
        #    - FREE (chat 2002) & Expired PRO (chat 3003) -> DEFER_EOD_FREE (2 deferred)
        #    - Muted PRO (chat 4004, alert_on_anomaly=False) -> SKIP_PREFERENCE (1 skipped)
        spike_tick = IncomingKafkaRecord(
            topic="idx.ticks.raw",
            key=b"BBCA",
            value=json.dumps(
                {
                    "ticker": "bbca.jk",
                    "trade_date": "2026-11-28",
                    "open_price": 10200.0,
                    "high_price": 10950.0,
                    "low_price": 10150.0,
                    "close_price": 10900.0,
                    "daily_change_pct": 6.8,
                    "volume": 210_000_000,
                    "volume_ratio": 4.2,
                    "is_anomaly_candidate": True,
                }
            ).encode("utf-8"),
        )
        spike_res = await processor.process_record(spike_tick)
        assert spike_res.status == "processed"
        assert spike_res.realtime_sent == 1
        assert spike_res.deferred_free == 2
        assert spike_res.skipped == 1
        assert len(sender.sent) == 1
        assert sender.sent[0][0] == 1001
        assert "Anomali lonjakan" in sender.sent[0][1]
        assert len(audit.events) == 1
        assert audit.events[0][0] == "BBCA"

        # 3. Duplicate spike tick within TTL cooldown -> SKIP_DUPLICATE (zero extra messages!)
        dup_res = await processor.process_record(spike_tick)
        assert dup_res.realtime_sent == 0
        assert dup_res.deferred_free == 0
        assert dup_res.skipped == 4
        assert len(sender.sent) == 1

        # 4. Critical PKPU disclosure on WSKT -> instant PRO alert (chat 1001)
        disc_rec = IncomingKafkaRecord(
            topic="idx.disclosures.raw",
            key=b"WSKT",
            value=json.dumps(
                {
                    "disclosure_id": "IDX-20261128-WSKT",
                    "ticker": "WSKT",
                    "published_at": "2026-11-28T17:15:00+07:00",
                    "title": "Informasi Permohonan PKPU dan Restrukturisasi Utang WSKT",
                    "category": "SPECIAL_MONITORING",
                    "attachment_url": "https://www.idx.co.id/StaticData/News/IDX-WSKT.pdf",
                    "filing_hash": "hash-wskt-pkpu-01",
                }
            ).encode("utf-8"),
        )
        disc_res = await processor.process_record(disc_rec)
        assert disc_res.status == "processed"
        assert disc_res.realtime_sent == 1
        assert "[CRITICAL]" in sender.sent[-1][1]
        assert "PKPU" in sender.sent[-1][1]

        # 5. Flush daily EOD digests -> FREE (2002) and Expired PRO (3003) receive 1 summary each
        digests_sent = await processor.flush_free_eod_digests()
        assert digests_sent == 2
        digest_chats = {chat for chat, txt in sender.sent[-2:] if "EOD Summary" in txt}
        assert digest_chats == {2002, 3003}

        # 6. user.subscription.updated event -> sends Pro welcome confirmation
        sub_rec = IncomingKafkaRecord(
            topic="user.subscription.updated",
            key=PRO_USER_ID.encode("utf-8"),
            value=json.dumps(
                {
                    "user_id": PRO_USER_ID,
                    "plan_tier": "PRO",
                    "pro_expires_at": "2027-01-18T00:00:00+00:00",
                    "external_tx_id": "mayar-tx-001",
                }
            ).encode("utf-8"),
        )
        sub_res = await processor.process_record(sub_rec)
        assert sub_res.status == "processed"
        assert sub_res.realtime_sent == 1
        assert "Arthala ID Pro Aktif!" in sender.sent[-1][1]

        # 7. Malformed JSON does not crash worker
        bad_rec = IncomingKafkaRecord(topic="idx.ticks.raw", key=b"BBCA", value=b"{not-json")
        bad_res = await processor.process_record(bad_rec)
        assert bad_res.status == "invalid"

    asyncio.run(_run())


def test_worker_mtls_ssl_context_and_250m_ram_dependency_isolation(tmp_path: Path) -> None:
    """Verify mTLS SSL loader and ensure ``apps/worker`` imports zero heavy ML/data packages."""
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
    ctx = build_kafka_ssl_context(ca_source=cert_pem, cert_source=cert_pem, key_source=key_pem)
    assert isinstance(ctx, ssl.SSLContext)
    assert ctx.verify_mode == ssl.CERT_REQUIRED

    # Quoted \n-escaped inline PEM & single-line base64 PEM (Coolify runtime env format)
    quoted_escaped_cert = f'"{cert_pem.replace(chr(10), "\\n")}"'
    b64_cert = base64.b64encode(cert_pem.encode("utf-8")).decode("ascii")
    b64_key = f"'{base64.b64encode(key_pem.encode('utf-8')).decode('ascii')}'"
    ctx_coolify = build_kafka_ssl_context(
        ca_source=b64_cert,
        cert_source=quoted_escaped_cert,
        key_source=b64_key,
    )
    assert isinstance(ctx_coolify, ssl.SSLContext)
    assert ctx_coolify.verify_mode == ssl.CERT_REQUIRED

    # Local PEM file path resolution
    ca_file = tmp_path / "ca.pem"
    ca_file.write_text(cert_pem, encoding="utf-8")
    ctx_file = build_kafka_ssl_context(
        ca_source=str(ca_file),
        cert_source=b64_cert,
        key_source=b64_key,
    )
    assert isinstance(ctx_file, ssl.SSLContext)

    with pytest.raises(ValueError, match="KAFKA_SSL_CA"):
        build_kafka_ssl_context(ca_source="   ", cert_source=b64_cert, key_source=b64_key)

    # Non-existent path & >255-char invalid credential raise FileNotFoundError (never ENAMETOOLONG)
    for bad_value in ("kafka-ssl/does-not-exist.pem", "x" * 600):
        with pytest.raises(FileNotFoundError, match="base64 PEM"):
            build_kafka_ssl_context(
                ca_source=bad_value,
                cert_source=b64_cert,
                key_source=b64_key,
            )

    # Logging hygiene: httpx/httpcore must never emit TELEGRAM_BOT_TOKEN URLs at INFO/DEBUG.
    configure_worker_logging("DEBUG")
    assert logging.getLogger("httpx").level == logging.WARNING
    assert logging.getLogger("httpcore").level == logging.WARNING
    configure_worker_logging("ERROR")
    assert logging.getLogger("httpx").level == logging.ERROR
    assert logging.getLogger("httpcore").level == logging.ERROR
    configure_worker_logging("INFO")

    # AGENTS.md §2.1: keep arthala-worker strictly inside 250m RAM (no ML/pandas/pyarrow/API).
    worker_root = Path(__file__).resolve().parents[1] / "worker"
    forbidden = (
        "pipelines.",
        "apps.api",
        "pandas",
        "numpy",
        "lightgbm",
        "shap",
        "pyarrow",
        "boto3",
        "mlflow",
        "evidently",
        "duckdb",
        "playwright",
        "fastapi",
    )
    for py_file in worker_root.rglob("*.py"):
        for line in py_file.read_text(encoding="utf-8").splitlines():
            stripped = line.strip()
            if stripped.startswith(("import ", "from ")):
                for banned in forbidden:
                    assert banned not in stripped, (
                        f"250m VPS RAM guardrail violation: {py_file.name} imports '{banned}'"
                    )


def test_kafka_backoff_supervisor_recovers_and_stops_promptly() -> None:
    """Verify exponential backoff reconnect, mid-stream recovery, empty-broker mode, & fast stop."""

    class _FlakyKafkaConsumer:
        def __init__(self) -> None:
            self.start_attempts = 0
            self.run_sessions = 0
            self.stop_calls = 0

        async def start(self) -> None:
            self.start_attempts += 1
            if self.start_attempts == 1:
                raise ConnectionError("broker DNS NXDOMAIN")
            if self.start_attempts == 2:
                raise OSError("temporary network reset")
            WORKER_KAFKA_CONNECTED.set(1)

        async def run_until_stopped(self, stop_event: asyncio.Event) -> None:
            self.run_sessions += 1
            if self.run_sessions == 1:
                raise RuntimeError("mid-stream broker disconnect")
            stop_event.set()

        async def stop(self) -> None:
            self.stop_calls += 1
            WORKER_KAFKA_CONNECTED.set(0)
            if self.stop_calls == 1:
                raise RuntimeError("secondary teardown error")

    async def _run() -> None:
        # 1. Fails start twice, recovers, survives mid-stream error, then stops cleanly.
        before_conn_err = WORKER_KAFKA_RECONNECTS_TOTAL.labels(
            reason="ConnectionError"
        )._value.get()
        before_runtime_err = WORKER_KAFKA_RECONNECTS_TOTAL.labels(
            reason="RuntimeError"
        )._value.get()

        consumer = _FlakyKafkaConsumer()
        stop_event = asyncio.Event()
        await run_kafka_consumer_with_backoff(
            consumer,
            stop_event=stop_event,
            bootstrap_servers="broker.example:26713",
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.02,
        )
        assert consumer.start_attempts == 4
        assert consumer.run_sessions == 2
        assert consumer.stop_calls == 4
        assert WORKER_KAFKA_CONNECTED._value.get() == 0.0
        assert (
            WORKER_KAFKA_RECONNECTS_TOTAL.labels(reason="ConnectionError")._value.get()
            == before_conn_err + 1
        )
        assert (
            WORKER_KAFKA_RECONNECTS_TOTAL.labels(reason="RuntimeError")._value.get()
            == before_runtime_err + 1
        )

        # 2. SIGTERM / stop_event interrupts a 30s backoff wait immediately (< 1s).
        class _AlwaysDownConsumer:
            def __init__(self) -> None:
                self.starts = 0
                self.stops = 0

            async def start(self) -> None:
                self.starts += 1
                raise ConnectionError("broker offline")

            async def run_until_stopped(self, stop_event: asyncio.Event) -> None:
                await stop_event.wait()

            async def stop(self) -> None:
                self.stops += 1

        down_consumer = _AlwaysDownConsumer()
        interrupt_event = asyncio.Event()

        async def _trigger_stop() -> None:
            await asyncio.sleep(0.05)
            interrupt_event.set()

        t0 = time.monotonic()
        stopper = asyncio.create_task(_trigger_stop())
        await run_kafka_consumer_with_backoff(
            down_consumer,
            stop_event=interrupt_event,
            bootstrap_servers="offline.example:26713",
            initial_backoff_seconds=30.0,
            max_backoff_seconds=60.0,
        )
        await stopper
        elapsed = time.monotonic() - t0
        assert down_consumer.starts == 1
        assert down_consumer.stops == 1
        assert elapsed < 1.0

        # 3. Blank bootstrap servers cleanly disables Kafka while keeping worker alive.
        idle_consumer = _AlwaysDownConsumer()
        idle_stop = asyncio.Event()
        idle_stop.set()
        await run_kafka_consumer_with_backoff(
            idle_consumer,
            stop_event=idle_stop,
            bootstrap_servers="   ",
        )
        assert idle_consumer.starts == 0
        assert idle_consumer.stops == 0
        assert WORKER_KAFKA_CONNECTED._value.get() == 0.0

    asyncio.run(_run())


def test_postgres_claim_telegram_link_token_validates_before_unbinding() -> None:
    """Verify invalid/expired tokens roll back without unbinding an existing Telegram chat."""

    class _FakeCursor:
        def __init__(self, responses: list[dict[str, Any] | None]) -> None:
            self._responses = list(responses)
            self.executed: list[tuple[str, tuple[Any, ...]]] = []

        async def __aenter__(self) -> _FakeCursor:
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

        async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
            self.executed.append((sql.strip(), params))

        async def fetchone(self) -> dict[str, Any] | None:
            if not self._responses:
                return None
            return self._responses.pop(0)

    class _FakeConn:
        def __init__(self, cur: _FakeCursor) -> None:
            self._cur = cur
            self.committed = False
            self.rolled_back = False

        async def __aenter__(self) -> _FakeConn:
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

        def cursor(self) -> _FakeCursor:
            return self._cur

        async def commit(self) -> None:
            self.committed = True

        async def rollback(self) -> None:
            self.rolled_back = True

    class _FakePool:
        def __init__(self, conn: _FakeConn) -> None:
            self._conn = conn

        def connection(self) -> _FakeConn:
            return self._conn

    async def _run() -> None:
        repo = PostgresWorkerRepository(WorkerSettings(APP_ENV="ci"))

        # 1. Blank token returns None immediately without touching the pool.
        assert (
            await repo.claim_telegram_link_token(
                token="   ",
                telegram_chat_id=1001,
                ttl_seconds=900,
            )
            is None
        )

        # 2. Invalid/expired token returns None, rolls back, and NEVER runs unbind_sql.
        cur_invalid = _FakeCursor([None])
        conn_invalid = _FakeConn(cur_invalid)
        repo._pool = _FakePool(conn_invalid)  # type: ignore[assignment]
        claimed_invalid = await repo.claim_telegram_link_token(
            token="bogus-token",
            telegram_chat_id=1001,
            ttl_seconds=900,
        )
        assert claimed_invalid is None
        assert conn_invalid.rolled_back is True
        assert conn_invalid.committed is False
        assert len(cur_invalid.executed) == 1
        assert "FOR UPDATE" in cur_invalid.executed[0][0]
        assert not any("telegram_chat_id = NULL" in sql for sql, _ in cur_invalid.executed)

        # 3. Valid unexpired token locks target, unbinds other accounts, claims, and commits.
        expected_row = {
            "id": PRO_USER_ID,
            "email": "pro@arthala.id",
            "full_name": "Pro Investor",
            "preferred_lang": "id",
            "telegram_chat_id": 1001,
            "plan_tier": "PRO",
            "pro_expires_at": None,
        }
        cur_valid = _FakeCursor([{"id": PRO_USER_ID}, expected_row])
        conn_valid = _FakeConn(cur_valid)
        repo._pool = _FakePool(conn_valid)  # type: ignore[assignment]
        claimed_valid = await repo.claim_telegram_link_token(
            token="fresh-valid-token",
            telegram_chat_id=1001,
            ttl_seconds=900,
        )
        assert claimed_valid == expected_row
        assert conn_valid.committed is True
        assert conn_valid.rolled_back is False
        assert len(cur_valid.executed) == 3
        assert "FOR UPDATE" in cur_valid.executed[0][0]
        assert "telegram_chat_id = NULL" in cur_valid.executed[1][0]
        assert cur_valid.executed[1][1] == (1001, PRO_USER_ID)
        assert "telegram_link_token = NULL" in cur_valid.executed[2][0]

    asyncio.run(_run())


def test_v15_dividend_safety_alerts_and_telegram_bot_enrichment() -> None:
    """Verify v1.5 dividend cut alerts, Kafka dividend enrichment, and /score /watchlist replies."""
    repo = _FakeWorkerRepository()
    repo.tickers["BBCA"]["dividend_safety_tier"] = "SAFE"
    repo.tickers["BBCA"]["dividend_cut_prob"] = 0.072
    repo.tickers["BBCA"]["latest_payout_ratio_pct"] = 54.0
    repo.tickers["WSKT"]["dividend_safety_tier"] = "AT_RISK"
    repo.tickers["WSKT"]["dividend_cut_prob"] = 0.785
    repo.tickers["WSKT"]["latest_payout_ratio_pct"] = 132.5

    settings = WorkerSettings(APP_ENV="ci", TELEGRAM_BOT_TOKEN="")
    engine = AlertRuleEngine(dedup_ttl_seconds=3600)

    # 1. SAFE dividend payload does not trigger a cut warning; AT_RISK escalates to CRITICAL
    safe_payload = DividendSafetyAlertPayload(
        ticker="BBCA",
        dividend_safety_tier="SAFE",
        dividend_cut_prob=0.072,
    )
    assert engine.evaluate_dividend_safety(safe_payload) is None

    risk_payload = DividendSafetyAlertPayload(
        ticker="WSKT",
        dividend_safety_tier="AT_RISK",
        dividend_cut_prob=0.785,
        dividend_per_share=60.0,
        payout_ratio_pct=132.5,
        cum_date="2026-04-28",
        top_reason_en="Stretched payout ratio (132.5%)",
        top_reason_id="Rasio payout tinggi (132.5%)",
    )
    div_alert = engine.evaluate_dividend_safety(risk_payload)
    assert div_alert is not None
    assert div_alert.alert_type == "DIVIDEND_ALERT"
    assert div_alert.severity == "CRITICAL"
    assert "78.5%" in div_alert.headline_en
    assert "78.5%" in div_alert.headline_id

    # 2. Kafka dividend disclosure automatically enriches with AT_RISK & escalates to CRITICAL
    async def _run() -> None:
        sender = _FakeAlertSender()
        audit = _FakeAuditPublisher()
        processor = WorkerEventProcessor(
            settings=settings,
            repo=repo,
            rule_engine=AlertRuleEngine(dedup_ttl_seconds=3600),
            sender=sender,
            audit_publisher=audit,
        )
        disc_record = IncomingKafkaRecord(
            topic=settings.kafka_topic_disclosures,
            partition=0,
            offset=99,
            key=b"WSKT",
            value=json.dumps(
                {
                    "ticker": "WSKT",
                    "title": "Jadwal Pembagian Dividen Tunai Tahun Buku 2025",
                    "category": "DIVIDEND",
                    "published_at": "2026-04-15T09:00:00Z",
                }
            ).encode("utf-8"),
        )
        outcome = await processor.process_record(disc_record)
        assert outcome.status == "processed"
        assert outcome.realtime_sent >= 1
        sent_texts = [text for _, text in sender.sent]
        assert any(
            "[CRITICAL]" in txt and "AT_RISK" in txt and "78.5%" in txt for txt in sent_texts
        )

        # 3. @ArthalaIDBot /score & /watchlist surface v1.5 dividend safety for FREE & PRO
        bot = TelegramCommandService(settings=settings, repo=repo)
        pro_score = await bot.handle_score(chat_id=1001, args=["WSKT"])
        assert "AT_RISK" in pro_score
        assert "78.5%" in pro_score

        free_score = await bot.handle_score(chat_id=2002, args=["BBCA"])
        assert "SAFE" in free_score
        assert "7.2%" not in free_score  # Exact probability remains PRO-gated

        pro_wl = await bot.handle_watchlist(chat_id=1001)
        assert "Div: [SAFE]" in pro_wl or "Div: [AT_RISK]" in pro_wl

    asyncio.run(_run())
