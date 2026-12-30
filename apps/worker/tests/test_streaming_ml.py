"""Offline unit & integration tests for Task 6.2 v1.5 Streaming Anomaly & Disclosure NLP."""

from __future__ import annotations

import asyncio
import json
import math
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from apps.worker.worker.anomaly_rules import AlertRuleEngine, DisclosurePayload, TickPayload
from apps.worker.worker.config import WorkerSettings
from apps.worker.worker.disclosure_nlp import (
    _MATERIALITY_NEGATION_PATTERNS,
    _RELIEF_PATTERNS,
    _SIGNAL_RULES,
    IndonesianDisclosureClassifier,
    normalize_idx_text,
)
from apps.worker.worker.kafka_consumer import IncomingKafkaRecord, WorkerEventProcessor
from apps.worker.worker.streaming_anomaly import (
    OnlineIsolationForest,
    StreamingTickAnomalyDetector,
    average_path_length,
)


def test_isolation_forest_path_length_math_and_outlier_separation() -> None:
    """Verify Liu et al. (2008) c(n) formula, deterministic seeding, and outlier separation."""
    assert average_path_length(0) == 0.0
    assert average_path_length(1) == 0.0
    assert average_path_length(2) == 1.0
    assert math.isclose(average_path_length(32), 6.085, abs_tol=0.05)
    assert math.isclose(average_path_length(256), 10.244, abs_tol=0.05)

    # Dense 4D standardized normal-like cluster around origin
    cluster: list[tuple[float, float, float, float]] = [
        (
            ((idx % 7) - 3) * 0.18,
            (((idx * 3) % 7) - 3) * 0.16,
            (((idx * 5) % 7) - 3) * 0.15,
            (((idx * 2) % 5) - 2) * 0.14,
        )
        for idx in range(40)
    ]
    unfitted = OnlineIsolationForest(n_trees=16, subsample_size=16, seed=42)
    assert unfitted.is_fitted is False
    assert unfitted.anomaly_score((0.0, 0.0, 0.0, 0.0)) == 0.0

    forest_a = OnlineIsolationForest(n_trees=32, subsample_size=32, seed=42)
    forest_b = OnlineIsolationForest(n_trees=32, subsample_size=32, seed=42)
    forest_a.fit(cluster)
    forest_b.fit(cluster)
    assert forest_a.is_fitted is True

    inlier_score = forest_a.anomaly_score((0.05, -0.04, 0.02, 0.01))
    outlier_score = forest_a.anomaly_score((6.2, 4.8, 5.5, 4.2))
    assert inlier_score == forest_b.anomaly_score((0.05, -0.04, 0.02, 0.01))
    assert outlier_score == forest_b.anomaly_score((6.2, 4.8, 5.5, 4.2))
    assert inlier_score < 0.55
    assert outlier_score >= 0.65
    assert outlier_score > inlier_score + 0.15


def test_streaming_tick_detector_causal_zscore_and_iforest_below_static_thresholds() -> None:
    """Detect subtle multivariate anomalies (<5% return & <2.5x vol) without false alarms."""
    detector = StreamingTickAnomalyDetector(
        price_spike_pct=5.0,
        volume_spike_ratio=2.5,
        window_size=60,
        min_samples=10,
        zscore_threshold=3.0,
        iforest_trees=24,
        iforest_threshold=0.62,
        seed=42,
    )

    # 1. Warm up with 24 calm blue-chip trading sessions (zero false alarms expected).
    for day in range(24):
        chg = ((day % 5) - 2) * 0.25  # -0.50% to +0.50%
        vol = 50_000_000 + ((day % 4) - 1) * 2_000_000
        close = 9500.0 + day * 5.0
        res = detector.evaluate(
            ticker="BBCA",
            close_price=close,
            daily_change_pct=chg,
            volume=vol,
            high_price=close * 1.006,
            low_price=close * 0.994,
            volume_ratio=None,  # Derived online from rolling volume window
            is_anomaly_candidate=False,
        )
        assert res.is_anomaly is False
        assert res.detectors_triggered == ()

    # 2. Subtle multivariate breakout: +3.2% (<5% static) & ~2.15x vol (<2.5x static) & 5.2% range.
    #    Static thresholds alone miss this, while online Z-score + Isolation Forest catch it!
    anomaly = detector.evaluate(
        ticker="BBCA",
        close_price=9920.0,
        daily_change_pct=3.2,
        volume=108_000_000,
        high_price=10180.0,
        low_price=9660.0,
        volume_ratio=None,
        is_anomaly_candidate=False,
    )
    assert anomaly.is_anomaly is True
    assert "threshold" not in anomaly.detectors_triggered
    assert "zscore" in anomaly.detectors_triggered
    assert "isolation_forest" in anomaly.detectors_triggered
    assert anomaly.severity in {"HIGH", "CRITICAL"}
    assert anomaly.composite_zscore is not None and anomaly.composite_zscore >= 3.0
    assert anomaly.iforest_score is not None and anomaly.iforest_score >= 0.62
    assert anomaly.effective_volume_ratio is not None and anomaly.effective_volume_ratio > 2.0
    assert "Online Z-Score" in anomaly.reason_en
    assert "Isolation Forest" in anomaly.reason_en
    assert "Z-Score Online" in anomaly.reason_id

    # 3. Winsorized baseline protection: a follow-through plunge the next day is STILL detected.
    follow_through = detector.evaluate(
        ticker="BBCA",
        close_price=9580.0,
        daily_change_pct=-3.4,
        volume=115_000_000,
        high_price=9960.0,
        low_price=9490.0,
        volume_ratio=None,
        is_anomaly_candidate=False,
    )
    assert follow_through.is_anomaly is True
    assert "zscore" in follow_through.detectors_triggered


def test_streaming_tick_detector_enforces_bounded_lru_ticker_memory_cap() -> None:
    """Ensure LRU eviction caps tracked ticker state strictly for the 250m VPS RAM budget."""
    detector = StreamingTickAnomalyDetector(
        window_size=20,
        max_tracked_tickers=32,
    )
    for idx in range(250):
        detector.evaluate(
            ticker=f"IDX{idx:03d}",
            close_price=1000.0,
            daily_change_pct=0.2,
            volume=1_000_000,
        )
    assert detector.tracked_ticker_count == 32


def test_indonesian_disclosure_nlp_lexicon_normalization_invariant() -> None:
    """Every lexicon & relief phrase must already be in canonical normalized/stemmed form."""
    for rule in _SIGNAL_RULES:
        assert normalize_idx_text(rule.phrase) == rule.phrase, (
            f"Signal phrase not canonically normalized: {rule.phrase!r}"
        )
    for phrase in (*_RELIEF_PATTERNS, *_MATERIALITY_NEGATION_PATTERNS):
        assert normalize_idx_text(phrase) == phrase, (
            f"Context pattern not canonically normalized: {phrase!r}"
        )


@pytest.mark.parametrize(
    ("title", "hint", "expected_cat", "expected_sev", "min_urg", "max_urg", "expect_relief"),
    [
        (
            "Informasi Permohonan PKPU dan Restrukturisasi Utang WSKT",
            "GENERAL",
            "SPECIAL_MONITORING",
            "CRITICAL",
            0.85,
            1.0,
            False,
        ),
        (
            "Pemberitahuan Penundaan Kewajiban Pembayaran Utang Entitas Anak",
            "GENERAL",
            "SPECIAL_MONITORING",
            "CRITICAL",
            0.80,
            1.0,
            False,
        ),
        (
            "Pengumuman Papan Pemantauan Khusus (FCA) dan Ekuitas Negatif",
            "GENERAL",
            "SPECIAL_MONITORING",
            "CRITICAL",
            0.85,
            1.0,
            False,
        ),
        (
            "Pengumuman Pencabutan Penghentian Sementara Perdagangan (Suspensi) Saham WSKT",
            "SPECIAL_MONITORING",
            "SPECIAL_MONITORING",
            "HIGH",
            0.40,
            0.80,
            True,
        ),
        (
            "Lifting of Suspension for Trading of Equity Securities",
            "SPECIAL_MONITORING",
            "SPECIAL_MONITORING",
            "HIGH",
            0.35,
            0.80,
            True,
        ),
        (
            "Keputusan RUPS: Tidak Membagikan Dividen Tahun Buku 2025",
            "DIVIDEND",
            "DIVIDEND",
            "CRITICAL",
            0.80,
            1.0,
            False,
        ),
        (
            "Jadwal Pembagian Dividen Tunai Interim Tahun Buku 2026 BBCA",
            "DIVIDEND",
            "DIVIDEND",
            "HIGH",
            0.60,
            0.99,
            False,
        ),
        (
            "Keterlambatan Penyampaian Laporan Keuangan Auditan Tahun 2025",
            "EARNINGS",
            "EARNINGS",
            "CRITICAL",
            0.80,
            1.0,
            False,
        ),
        (
            "Penyampaian Laporan Keuangan Interim Kuartal III 2026",
            "EARNINGS",
            "EARNINGS",
            "HIGH",
            0.50,
            0.95,
            False,
        ),
        (
            "Keterbukaan Informasi Penambahan Modal Dengan HMETD (Rights Issue)",
            "GENERAL",
            "CORPORATE_ACTION",
            "HIGH",
            0.65,
            0.99,
            False,
        ),
        (
            "Rencana Pembelian Kembali Saham (Buyback) Perseroan",
            "GENERAL",
            "CORPORATE_ACTION",
            "HIGH",
            0.55,
            0.99,
            False,
        ),
        (
            "Informasi Pemeriksaan OJK atas Dugaan Fraud Laporan Keuangan",
            "GENERAL",
            "GOVERNANCE",
            "CRITICAL",
            0.85,
            1.0,
            False,
        ),
        (
            "Keterbukaan Informasi Pengunduran Diri Direktur Utama Perseroan",
            "GENERAL",
            "GOVERNANCE",
            "HIGH",
            0.65,
            0.90,
            False,
        ),
        (
            "Klarifikasi Berita Media: Tidak Terdapat Kejadian atau Fakta Material",
            "GENERAL",
            "GENERAL",
            "MEDIUM",
            0.05,
            0.35,
            True,
        ),
        (
            "Laporan Bulanan Registrasi Pemegang Efek Bulan November 2026",
            "GENERAL",
            "GENERAL",
            "MEDIUM",
            0.05,
            0.35,
            False,
        ),
    ],
)
def test_indonesian_disclosure_nlp_classifies_idx_filings_accurately(
    title: str,
    hint: str,
    expected_cat: str,
    expected_sev: str,
    min_urg: float,
    max_urg: float,
    expect_relief: bool,
) -> None:
    """Verify multi-category Indonesian & English IDX disclosure urgency & negation handling."""
    clf = IndonesianDisclosureClassifier()
    res = clf.classify(title=title, hint_category=hint)
    assert res.category == expected_cat
    assert res.severity == expected_sev
    assert min_urg <= res.urgency_score <= max_urg
    assert res.is_negated_or_relief is expect_relief
    assert res.rationale_en.strip()
    assert res.rationale_id.strip()


def test_worker_pipeline_surfaces_v15_ml_and_nlp_metadata_in_alerts_and_audit() -> None:
    """Verify AlertRuleEngine & WorkerEventProcessor propagate Z-score/iForest/NLP telemetry."""
    now = datetime.now(tz=UTC)

    class _MiniRepo:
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
            del token, telegram_chat_id, ttl_seconds
            return None

        async def get_user_by_chat_id(self, telegram_chat_id: int) -> dict[str, Any] | None:
            del telegram_chat_id
            return None

        async def get_user_by_id(self, user_id: str) -> dict[str, Any] | None:
            del user_id
            return None

        async def get_user_watchlist(self, user_id: str) -> list[dict[str, Any]]:
            del user_id
            return []

        async def get_ticker_score(self, ticker: str) -> dict[str, Any] | None:
            return {
                "ticker": ticker,
                "dividend_safety_tier": "WATCH",
                "dividend_cut_prob": 0.42,
                "latest_payout_ratio_pct": 88.0,
            }

        async def get_watchers_for_ticker(self, ticker: str) -> list[dict[str, Any]]:
            return [
                {
                    "user_id": "u-pro-id",
                    "email": "pro@arthala.id",
                    "preferred_lang": "id",
                    "telegram_chat_id": 7771,
                    "plan_tier": "PRO",
                    "pro_expires_at": now + timedelta(days=30),
                    "ticker": ticker,
                    "alert_on_disclosure": True,
                    "alert_on_anomaly": True,
                    "alert_on_dividend": True,
                    "alert_on_risk_shift": True,
                },
                {
                    "user_id": "u-pro-en",
                    "email": "global@arthala.id",
                    "preferred_lang": "en",
                    "telegram_chat_id": 7772,
                    "plan_tier": "PRO",
                    "pro_expires_at": now + timedelta(days=30),
                    "ticker": ticker,
                    "alert_on_disclosure": True,
                    "alert_on_anomaly": True,
                    "alert_on_dividend": True,
                    "alert_on_risk_shift": True,
                },
            ]

        async def get_system_status_summary(self) -> dict[str, Any]:
            return {}

    class _Sender:
        def __init__(self) -> None:
            self.messages: list[tuple[int, str]] = []

        async def send_message(self, chat_id: int, text: str) -> None:
            self.messages.append((chat_id, text))

    class _Audit:
        def __init__(self) -> None:
            self.records: list[dict[str, Any]] = []

        async def publish_alert(self, *, key: bytes, value: bytes) -> None:
            del key
            self.records.append(json.loads(value.decode("utf-8")))

    async def _run() -> None:
        settings = WorkerSettings(
            APP_ENV="ci",
            WORKER_ANOMALY_MIN_SAMPLES=10,
            WORKER_ANOMALY_ZSCORE_THRESHOLD=3.0,
            WORKER_ANOMALY_IFOREST_THRESHOLD=0.62,
        )
        rules = AlertRuleEngine(
            price_spike_pct=settings.anomaly_price_spike_pct,
            volume_spike_ratio=settings.anomaly_volume_spike_ratio,
            dedup_ttl_seconds=3600,
            anomaly_window_size=settings.anomaly_window_size,
            anomaly_min_samples=settings.anomaly_min_samples,
            anomaly_zscore_threshold=settings.anomaly_zscore_threshold,
            anomaly_iforest_trees=settings.anomaly_iforest_trees,
            anomaly_iforest_threshold=settings.anomaly_iforest_threshold,
        )
        sender = _Sender()
        audit = _Audit()
        processor = WorkerEventProcessor(
            settings=settings,
            repo=_MiniRepo(),
            rule_engine=rules,
            sender=sender,
            audit_publisher=audit,
        )

        # Warm up 18 calm TLKM ticks directly through Kafka processor
        for idx in range(18):
            calm = IncomingKafkaRecord(
                topic="idx.ticks.raw",
                key=b"TLKM",
                value=json.dumps(
                    {
                        "ticker": "TLKM",
                        "trade_date": f"2026-10-{idx + 1:02d}",
                        "open_price": 2900.0,
                        "high_price": 2920.0,
                        "low_price": 2885.0,
                        "close_price": 2900.0 + (idx % 3) * 5.0,
                        "daily_change_pct": ((idx % 3) - 1) * 0.25,
                        "volume": 40_000_000 + (idx % 3) * 1_500_000,
                        "is_anomaly_candidate": False,
                    }
                ).encode("utf-8"),
            )
            outcome = await processor.process_record(calm)
            assert outcome.status == "no_alert"

        # Subtle multivariate tick breakout (<5% & <2.5x) triggers Z-score + Isolation Forest
        spike = IncomingKafkaRecord(
            topic="idx.ticks.raw",
            key=b"TLKM",
            value=json.dumps(
                {
                    "ticker": "TLKM",
                    "trade_date": "2026-10-25",
                    "open_price": 2910.0,
                    "high_price": 3070.0,
                    "low_price": 2890.0,
                    "close_price": 3010.0,
                    "daily_change_pct": 3.4,
                    "volume": 92_000_000,
                    "is_anomaly_candidate": False,
                }
            ).encode("utf-8"),
        )
        spike_out = await processor.process_record(spike)
        assert spike_out.status == "processed"
        assert spike_out.realtime_sent == 2
        id_msg = next(msg for cid, msg in sender.messages if cid == 7771)
        en_msg = next(msg for cid, msg in sender.messages if cid == 7772)
        assert "Sinyal (ML v1.5):" in id_msg and "Z-Score Online" in id_msg
        assert "Signal (v1.5 ML):" in en_msg and "Online Z-Score" in en_msg
        assert audit.records[0]["z_score"] >= 3.0
        assert audit.records[0]["anomaly_score"] is not None
        assert "zscore" in audit.records[0]["detectors"]

        # Indonesian dividend omission disclosure escalates to CRITICAL with NLP telemetry
        omit_disc = IncomingKafkaRecord(
            topic="idx.disclosures.raw",
            key=b"TLKM",
            value=json.dumps(
                {
                    "disclosure_id": "IDX-20261026-TLKM",
                    "ticker": "TLKM",
                    "published_at": "2026-10-26T10:00:00+07:00",
                    "title": "Hasil RUPS: Perseroan Tidak Membagikan Dividen Tahun Buku 2025",
                    "category": "GENERAL",
                    "filing_hash": "hash-tlkm-omit-01",
                }
            ).encode("utf-8"),
        )
        disc_out = await processor.process_record(omit_disc)
        assert disc_out.status == "processed"
        assert disc_out.realtime_sent == 2
        latest_en = [msg for cid, msg in sender.messages if cid == 7772][-1]
        latest_id = [msg for cid, msg in sender.messages if cid == 7771][-1]
        assert "[CRITICAL]" in latest_en and "Urgency (v1.5 NLP):" in latest_en
        assert "[CRITICAL]" in latest_id and "Urgensi (NLP v1.5):" in latest_id
        assert audit.records[-1]["category"] == "DIVIDEND"
        assert audit.records[-1]["urgency_score"] >= 0.80
        assert "tidak bagi dividen" in audit.records[-1]["matched_signals"]

        # Direct rule-engine helpers stay clean for isolated unit calls
        direct_tick = rules.evaluate_tick(
            TickPayload(
                ticker="ASII",
                trade_date="2026-10-26",
                close_price=5500.0,
                daily_change_pct=6.5,
                volume=100_000_000,
                volume_ratio=3.2,
            )
        )
        assert direct_tick is not None and "threshold" in direct_tick.detectors
        direct_disc = rules.evaluate_disclosure(
            DisclosurePayload(
                ticker="ASII",
                title="Pengumuman Pencabutan Suspensi Saham ASII",
                category="SPECIAL_MONITORING",
            )
        )
        assert direct_disc.severity == "HIGH"
        assert direct_disc.urgency_score is not None

    asyncio.run(_run())
