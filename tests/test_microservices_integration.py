"""Cross-service offline integration tests for Arthala ID microservices (Task 3.5).

Validates end-to-end contracts across:
1. FastAPI (`apps/api` via `TestClient`) + shared Neon store + `@ArthalaIDBot` (`apps/worker`).
2. Historical Kafka Replay Producer (`pipelines/replay`) -> Mocked Kafka broker ->
   Async Kafka Alert Consumer (`apps/worker`) with Free vs. Pro dispatch rules.
3. Subscription upgrade event (`user.subscription.updated`) unlocking real-time PRO alerts.
4. On-demand LightGBM + SHAP inference endpoint & Prometheus `/metrics` instrumentation.
5. `run_worker` async startup & graceful `stop_event` teardown lifecycle.

Note: Mayar.id QRIS webhook endpoint (`POST /v1/webhooks/mayar`) integration tests are
tracked with Task 3.2 once Mayar.id merchant KYC clears.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from unittest.mock import AsyncMock, MagicMock, patch

import joblib
import lightgbm as lgb
import numpy as np
import pandas as pd
from fastapi.testclient import TestClient

from apps.api.app.core.config import ApiSettings
from apps.api.app.core.db import normalize_ticker_symbol
from apps.api.app.core.security import create_access_token
from apps.api.app.main import create_app
from apps.api.app.ml.model_loader import DistressInferenceService
from apps.api.app.ml.shap_mapper import MODEL_FEATURE_COLUMNS
from apps.worker.worker.anomaly_rules import AlertRuleEngine
from apps.worker.worker.config import WorkerSettings
from apps.worker.worker.kafka_consumer import IncomingKafkaRecord, WorkerEventProcessor
from apps.worker.worker.main import run_worker
from apps.worker.worker.telegram_bot import TelegramCommandService
from pipelines.replay.producer import (
    FixtureReplaySourceReader,
    HistoricalKafkaReplayProducer,
    ReplaySettings,
)

TEST_SIGNING_KEY = "integration-test-key-0000"
PRO_USER_ID = "10000000-0000-0000-0000-000000000001"
FREE_USER_ID = "20000000-0000-0000-0000-000000000002"


class _MockKafkaBroker:
    """In-memory Kafka broker bridging `pipelines.replay` producer and `apps.worker` consumer."""

    def __init__(self) -> None:
        self.started: bool = False
        self.stopped: bool = False
        self.records: list[IncomingKafkaRecord] = []

    async def start(self) -> None:
        self.started = True

    async def send_and_wait(self, topic: str, *, key: bytes, value: bytes) -> None:
        self.records.append(
            IncomingKafkaRecord(
                topic=topic,
                key=key,
                value=value,
                partition=0,
                offset=len(self.records),
            )
        )

    async def stop(self) -> None:
        self.stopped = True

    async def publish_alert(self, *, key: bytes, value: bytes) -> None:
        await self.send_and_wait("alerts.dispatch", key=key, value=value)


class _FakeTelegramGateway:
    """Captures outgoing Telegram messages sent by `arthala-worker`."""

    def __init__(self) -> None:
        self.messages: list[tuple[int, str]] = []

    async def send_message(self, chat_id: int, text: str) -> None:
        self.messages.append((chat_id, text))


class _SharedInMemoryNeonStore:
    """Shared offline Postgres double implementing both API & Worker repository contracts."""

    def __init__(self) -> None:
        now = datetime.now(tz=UTC)
        self.opened = False
        self.closed = False
        self.db_ok = True
        self.api_keys: dict[str, dict[str, Any]] = {}
        self.api_usage_daily: dict[tuple[str, date, str], dict[str, Any]] = {}
        self.users: dict[str, dict[str, Any]] = {
            PRO_USER_ID: {
                "id": PRO_USER_ID,
                "email": "pro.investor@arthala.id",
                "full_name": "Pro Investor",
                "preferred_lang": "id",
                "telegram_chat_id": None,
                "telegram_link_token": None,
                "token_updated_at": now,
                "plan_tier": "PRO",
                "pro_expires_at": now + timedelta(days=30),
            },
            FREE_USER_ID: {
                "id": FREE_USER_ID,
                "email": "free.investor@arthala.id",
                "full_name": "Free Investor",
                "preferred_lang": "en",
                "telegram_chat_id": None,
                "telegram_link_token": None,
                "token_updated_at": now,
                "plan_tier": "FREE",
                "pro_expires_at": None,
            },
        }
        self.tickers: dict[str, dict[str, Any]] = {
            "BBCA": {
                "ticker": "BBCA",
                "company_name": "PT Bank Central Asia Tbk",
                "sector": "Financials",
                "sub_sector": "Banks",
                "listing_board": "Main",
                "special_notations": [],
                "is_active": True,
                "as_of_date": date(2026, 11, 28),
                "close_price": 10250.0,
                "daily_change_pct": 1.25,
                "volume": 65_000_000,
                "market_cap_idr": 1_260_000_000_000_000.0,
                "ttm_eps": 430.5,
                "per_ttm": 23.8,
                "pbv": 4.9,
                "roe_pct": 21.5,
                "der": 4.8,
                "rev_growth_yoy_pct": 10.2,
                "net_inc_growth_yoy_pct": 12.6,
                "dividend_yield_pct": 2.95,
                "altman_z_score": 7.25,
                "beneish_m_score": -2.75,
                "distress_prob": 0.041,
                "risk_tier": "SAFE",
                "shap_top3_en": [
                    {
                        "feature": "altman_z_score",
                        "label": "Altman Z-Score",
                        "feature_value": 7.25,
                        "formatted_value": "7.25",
                        "shap_value": -1.10,
                        "direction": "reduces_risk",
                        "impact_magnitude": "high",
                        "reason": "Strong Altman Z-Score (7.25): comfortable solvency cushion",
                    }
                ],
                "shap_top3_id": [
                    {
                        "feature": "altman_z_score",
                        "label": "Altman Z-Score",
                        "feature_value": 7.25,
                        "formatted_value": "7.25",
                        "shap_value": -1.10,
                        "direction": "reduces_risk",
                        "impact_magnitude": "high",
                        "reason": "Altman Z-Score kuat (7.25): bantalan solvabilitas sangat aman",
                    }
                ],
                "model_version": "arthala-distress-lgbm-v3",
                "updated_at": now,
            },
            "BBRI": {
                "ticker": "BBRI",
                "company_name": "PT Bank Rakyat Indonesia (Persero) Tbk",
                "sector": "Financials",
                "sub_sector": "Banks",
                "listing_board": "Main",
                "special_notations": [],
                "is_active": True,
                "as_of_date": date(2026, 11, 28),
                "close_price": 4850.0,
                "daily_change_pct": -0.4,
                "volume": 92_000_000,
                "market_cap_idr": 735_000_000_000_000.0,
                "ttm_eps": 398.0,
                "per_ttm": 12.2,
                "pbv": 2.3,
                "roe_pct": 18.8,
                "der": 5.4,
                "rev_growth_yoy_pct": 8.1,
                "net_inc_growth_yoy_pct": 6.4,
                "dividend_yield_pct": 6.8,
                "altman_z_score": 5.1,
                "beneish_m_score": -2.4,
                "distress_prob": 0.082,
                "risk_tier": "SAFE",
                "shap_top3_en": [],
                "shap_top3_id": [],
                "model_version": "arthala-distress-lgbm-v3",
                "updated_at": now,
            },
        }
        self.watchlists: dict[tuple[str, str], dict[str, Any]] = {}
        self.pipelines: list[dict[str, Any]] = [
            {
                "run_id": "run-etl-01",
                "pipeline_name": "daily_idx_etl",
                "status": "SUCCESS",
                "rows_processed": 1200,
                "rows_quarantined": 1,
                "watermark_value": "2026-11-28",
                "drift_detected": False,
                "started_at": now - timedelta(hours=2),
                "finished_at": now - timedelta(hours=1, minutes=55),
            }
        ]

    # --- Shared lifecycle ----------------------------------------------------
    async def open(self) -> None:
        self.opened = True

    async def close(self) -> None:
        self.closed = True

    async def ping(self) -> bool:
        return self.db_ok

    # --- ApiRepositoryProtocol methods ---------------------------------------
    async def query_screener(
        self,
        *,
        q: str | None = None,
        sector: str | None = None,
        risk_tier: Literal["SAFE", "WATCH", "HIGH_RISK"] | None = None,
        min_per: float | None = None,
        max_per: float | None = None,
        min_pbv: float | None = None,
        max_pbv: float | None = None,
        min_roe: float | None = None,
        max_der: float | None = None,
        min_dividend_yield: float | None = None,
        only_fca: bool | None = None,
        sort_by: str = "market_cap_idr",
        sort_dir: Literal["asc", "desc"] = "desc",
        page: int = 1,
        page_size: int = 25,
    ) -> tuple[list[dict[str, Any]], int, list[str]]:
        rows = list(self.tickers.values())
        if q:
            ql = q.lower()
            rows = [
                r for r in rows if ql in r["ticker"].lower() or ql in str(r["company_name"]).lower()
            ]
        if sector:
            rows = [r for r in rows if r.get("sector") == sector]
        if risk_tier:
            rows = [r for r in rows if r.get("risk_tier") == risk_tier]
        rows.sort(key=lambda r: float(r.get(sort_by) or 0.0), reverse=(sort_dir == "desc"))
        sectors = sorted({str(r["sector"]) for r in self.tickers.values() if r.get("sector")})
        start = (page - 1) * page_size
        return rows[start : start + page_size], len(rows), sectors

    async def get_ticker_profile_and_latest(self, ticker: str) -> dict[str, Any] | None:
        return self.tickers.get(normalize_ticker_symbol(ticker))

    async def get_quarterly_financials(
        self, ticker: str, *, limit: int = 12
    ) -> list[dict[str, Any]]:
        return []

    async def get_ticker_dividends(self, ticker: str, *, limit: int = 12) -> list[dict[str, Any]]:
        return []

    async def get_price_series(self, ticker: str, *, days: int = 180) -> list[dict[str, Any]]:
        return []

    async def query_dividend_calendar(
        self,
        *,
        from_date: date | None = None,
        to_date: date | None = None,
        ticker: str | None = None,
        upcoming_only: bool = False,
        page: int = 1,
        page_size: int = 50,
    ) -> tuple[list[dict[str, Any]], int]:
        return [], 0

    async def get_user_by_id(self, user_id: str) -> dict[str, Any] | None:
        user = self.users.get(user_id)
        return dict(user) if user is not None else None

    async def get_watchlist(self, user_id: str) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        for (uid, ticker), prefs in self.watchlists.items():
            if uid != user_id:
                continue
            row = self.tickers[ticker]
            items.append({**prefs, **row, "ticker": ticker})
        items.sort(key=lambda r: str(r["ticker"]))
        return items

    async def ticker_exists(self, ticker: str) -> bool:
        return normalize_ticker_symbol(ticker) in self.tickers

    async def is_ticker_in_watchlist(self, user_id: str, ticker: str) -> bool:
        return (user_id, normalize_ticker_symbol(ticker)) in self.watchlists

    async def count_watchlist(self, user_id: str) -> int:
        return sum(1 for (uid, _) in self.watchlists if uid == user_id)

    async def upsert_watchlist_item(
        self,
        *,
        user_id: str,
        ticker: str,
        alert_on_disclosure: bool,
        alert_on_anomaly: bool,
        alert_on_dividend: bool,
        alert_on_risk_shift: bool,
    ) -> dict[str, Any]:
        norm = normalize_ticker_symbol(ticker)
        prefs = {
            "user_id": user_id,
            "ticker": norm,
            "alert_on_disclosure": alert_on_disclosure,
            "alert_on_anomaly": alert_on_anomaly,
            "alert_on_dividend": alert_on_dividend,
            "alert_on_risk_shift": alert_on_risk_shift,
            "created_at": datetime.now(tz=UTC),
        }
        self.watchlists[(user_id, norm)] = prefs
        return {**prefs, **self.tickers[norm]}

    async def delete_watchlist_item(self, *, user_id: str, ticker: str) -> bool:
        return self.watchlists.pop((user_id, normalize_ticker_symbol(ticker)), None) is not None

    async def set_telegram_link_token(self, *, user_id: str, token: str) -> None:
        self.users[user_id]["telegram_link_token"] = token
        self.users[user_id]["token_updated_at"] = datetime.now(tz=UTC)

    async def get_system_status_snapshot(self) -> dict[str, Any]:
        return {
            "pipelines": list(self.pipelines),
            "tickers_tracked": len(self.tickers),
            "latest_data_date": date(2026, 11, 28),
            "active_model_version": "arthala-distress-lgbm-v3",
            "total_rows_quarantined_recent": 1,
            "drift_detected": False,
        }

    # --- WorkerRepositoryProtocol methods ------------------------------------
    async def claim_telegram_link_token(
        self,
        *,
        token: str,
        telegram_chat_id: int,
        ttl_seconds: int,
    ) -> dict[str, Any] | None:
        now = datetime.now(tz=UTC)
        for user in self.users.values():
            if user.get("telegram_link_token") != token:
                continue
            updated_at = user["token_updated_at"]
            if (now - updated_at).total_seconds() > ttl_seconds:
                return None
            for other in self.users.values():
                if other["id"] != user["id"] and other.get("telegram_chat_id") == telegram_chat_id:
                    other["telegram_chat_id"] = None
            user["telegram_chat_id"] = telegram_chat_id
            user["telegram_link_token"] = None
            return dict(user)
        return None

    async def get_user_by_chat_id(self, telegram_chat_id: int) -> dict[str, Any] | None:
        for user in self.users.values():
            if user.get("telegram_chat_id") == telegram_chat_id:
                return dict(user)
        return None

    async def get_user_watchlist(self, user_id: str) -> list[dict[str, Any]]:
        return await self.get_watchlist(user_id)

    async def get_ticker_score(self, ticker: str) -> dict[str, Any] | None:
        row = self.tickers.get(normalize_ticker_symbol(ticker))
        return dict(row) if row is not None else None

    async def get_watchers_for_ticker(self, ticker: str) -> list[dict[str, Any]]:
        norm = normalize_ticker_symbol(ticker)
        results: list[dict[str, Any]] = []
        for (uid, t), prefs in self.watchlists.items():
            if t != norm:
                continue
            user = self.users[uid]
            if user.get("telegram_chat_id") is None:
                continue
            results.append(
                {
                    "user_id": uid,
                    "email": user["email"],
                    "ticker": norm,
                    "telegram_chat_id": user["telegram_chat_id"],
                    "preferred_lang": user["preferred_lang"],
                    "plan_tier": user["plan_tier"],
                    "pro_expires_at": user["pro_expires_at"],
                    "alert_on_disclosure": prefs["alert_on_disclosure"],
                    "alert_on_anomaly": prefs["alert_on_anomaly"],
                    "alert_on_dividend": prefs["alert_on_dividend"],
                    "alert_on_risk_shift": prefs["alert_on_risk_shift"],
                }
            )
        return results

    async def get_system_status_summary(self) -> dict[str, Any]:
        return {
            "tickers_tracked": len(self.tickers),
            "latest_data_date": date(2026, 11, 28),
            "active_model_version": "arthala-distress-lgbm-v3",
            "drift_detected": False,
            "pipelines": list(self.pipelines),
        }

    # --- v2 Pro Developer API Tier methods (ApiRepositoryProtocol) -----------

    async def create_api_key(
        self,
        *,
        user_id: str,
        name: str,
        key_prefix: str,
        key_hash: str,
        scopes: list[str],
        rate_limit_per_min: int,
        daily_quota: int,
        expires_at: datetime | None,
    ) -> dict[str, Any]:
        key_id = str(uuid.uuid4())
        row = {
            "id": key_id,
            "user_id": user_id,
            "name": name,
            "key_prefix": key_prefix,
            "key_hash": key_hash,
            "scopes": list(scopes),
            "rate_limit_per_min": rate_limit_per_min,
            "daily_quota": daily_quota,
            "is_active": True,
            "last_used_at": None,
            "expires_at": expires_at,
            "revoked_at": None,
            "created_at": datetime.now(tz=UTC),
        }
        self.api_keys[key_id] = row
        return {**row, "requests_today": 0, "total_requests": 0}

    async def list_api_keys(self, user_id: str) -> list[dict[str, Any]]:
        return [
            {**row, "requests_today": 0, "total_requests": 0}
            for row in self.api_keys.values()
            if row["user_id"] == user_id
        ]

    async def count_active_api_keys(self, user_id: str) -> int:
        return sum(
            1
            for row in self.api_keys.values()
            if row["user_id"] == user_id and row["is_active"] and row["revoked_at"] is None
        )

    async def get_api_key_by_hash(self, key_hash: str) -> dict[str, Any] | None:
        for row in self.api_keys.values():
            if row["key_hash"] == key_hash:
                owner = self.users.get(row["user_id"])
                if owner is None:
                    return None
                return {
                    **row,
                    "user_email": owner["email"],
                    "user_full_name": owner.get("full_name"),
                    "user_preferred_lang": owner.get("preferred_lang", "en"),
                    "user_telegram_chat_id": owner.get("telegram_chat_id"),
                    "user_plan_tier": owner.get("plan_tier", "FREE"),
                    "user_pro_expires_at": owner.get("pro_expires_at"),
                }
        return None

    async def revoke_api_key(self, *, user_id: str, key_id: str) -> bool:
        row = self.api_keys.get(key_id)
        if row is None or row["user_id"] != user_id or not row["is_active"]:
            return False
        row["is_active"] = False
        row["revoked_at"] = datetime.now(tz=UTC)
        return True

    async def get_api_key_daily_usage_count(
        self,
        *,
        api_key_id: str,
        usage_date: date,
    ) -> int:
        return sum(
            int(u["request_count"])
            for (u_kid, u_date, _), u in self.api_usage_daily.items()
            if u_kid == api_key_id and u_date == usage_date
        )

    async def record_api_usage(
        self,
        *,
        api_key_id: str,
        usage_date: date,
        endpoint_group: str,
        is_error: bool,
        is_rate_limited: bool,
        latency_ms: float,
    ) -> None:
        entry = self.api_usage_daily.setdefault(
            (api_key_id, usage_date, endpoint_group),
            {
                "request_count": 0,
                "error_count": 0,
                "rate_limited_count": 0,
                "total_latency_ms": 0.0,
            },
        )
        if is_rate_limited:
            entry["rate_limited_count"] += 1
        else:
            entry["request_count"] += 1
            if is_error:
                entry["error_count"] += 1
            entry["total_latency_ms"] += max(0.0, float(latency_ms))

    async def get_developer_usage_summary(
        self,
        *,
        user_id: str,
        days: int = 14,
    ) -> dict[str, Any]:
        return {
            "days": max(1, min(90, days)),
            "requests_today": 0,
            "daily": [],
            "by_endpoint": [],
        }


def _create_trained_bundle(path: Path) -> Path:
    rng = np.random.default_rng(7)
    rows: list[dict[str, float]] = []
    labels: list[int] = []
    for idx in range(48):
        is_risk = idx % 2 == 1
        rows.append(
            {
                "is_banking_sector": 0.0,
                "annualized_eps": float(-85.0 if is_risk else 320.0),
                "per_ttm": float(-5.0 if is_risk else 14.0),
                "pbv": float(0.5 if is_risk else 2.2),
                "roe_pct": float(-14.0 if is_risk else 19.0),
                "der": float(5.5 if is_risk else 0.6),
                "leverage_assets_ratio": float(0.94 if is_risk else 0.48),
                "equity_to_assets_ratio": float(0.06 if is_risk else 0.52),
                "rev_growth_yoy_pct": float(-28.0 if is_risk else 12.0),
                "net_inc_growth_yoy_pct": float(-60.0 if is_risk else 15.0),
                "dividend_yield_pct": float(0.0 if is_risk else 4.2),
                "dividend_streak_3y": float(0.0 if is_risk else 3.0),
                "accruals_ratio": float(0.19 if is_risk else -0.04) + float(rng.normal(0, 0.01)),
                "altman_z_score": float(1.15 if is_risk else 6.80) + float(rng.normal(0, 0.2)),
                "beneish_m_score": float(-1.05 if is_risk else -2.75) + float(rng.normal(0, 0.1)),
                "short_term_debt_pressure": float(11.0 if is_risk else 0.5),
                "altman_z_sector_pct": float(10.0 if is_risk else 85.0),
                "roe_sector_pct": float(8.0 if is_risk else 82.0),
                "der_sector_pct": float(94.0 if is_risk else 25.0),
                "accruals_sector_pct": float(92.0 if is_risk else 20.0),
                "beneish_m_sector_pct": float(90.0 if is_risk else 18.0),
            }
        )
        labels.append(1 if is_risk else 0)

    x_df = pd.DataFrame(rows, columns=list(MODEL_FEATURE_COLUMNS))
    model = lgb.LGBMClassifier(
        n_estimators=20,
        learning_rate=0.1,
        num_leaves=7,
        max_depth=3,
        min_child_samples=5,
        random_state=42,
        verbose=-1,
    )
    model.fit(x_df, np.asarray(labels, dtype=int))
    bundle = {
        "model": model,
        "feature_columns": list(MODEL_FEATURE_COLUMNS),
        "risk_thresholds": {"watch": 0.30, "high_risk": 0.65},
        "model_version": "arthala-distress-lgbm-v3",
        "run_id": "integration-run-v3",
    }
    joblib.dump(bundle, path, compress=3)
    return path


def test_end_to_end_api_telegram_link_replay_kafka_and_worker_dispatch(tmp_path: Path) -> None:
    """Verify full cross-service flow: FastAPI -> Telegram link -> Kafka Replay -> Worker alerts."""
    store = _SharedInMemoryNeonStore()
    bundle_path = _create_trained_bundle(tmp_path / "model_bundle.joblib")

    api_settings = ApiSettings(
        APP_ENV="ci",
        API_JWT_SECRET=TEST_SIGNING_KEY,
        API_MODEL_BUNDLE_PATH=str(bundle_path),
        API_LOAD_MODEL_FROM_S3=False,
    )
    inference = DistressInferenceService(api_settings)
    app = create_app(settings=api_settings, repo=store, inference=inference)

    pro_jwt = create_access_token(
        user_id=PRO_USER_ID,
        email="pro.investor@arthala.id",
        secret=TEST_SIGNING_KEY,
    )
    free_jwt = create_access_token(
        user_id=FREE_USER_ID,
        email="free.investor@arthala.id",
        secret=TEST_SIGNING_KEY,
    )
    pro_headers = {"Authorization": f"Bearer {pro_jwt}"}
    free_headers = {"Authorization": f"Bearer {free_jwt}"}

    # 1. Users manage watchlists & request single-use Telegram link tokens via FastAPI TestClient.
    with TestClient(app) as client:
        assert (
            client.post("/v1/watchlist", json={"ticker": "BBCA"}, headers=pro_headers).status_code
            == 201
        )
        assert (
            client.post("/v1/watchlist", json={"ticker": "BBCA"}, headers=free_headers).status_code
            == 201
        )

        pro_link_resp = client.post("/v1/watchlist/telegram-link", headers=pro_headers)
        free_link_resp = client.post("/v1/watchlist/telegram-link", headers=free_headers)
        assert pro_link_resp.status_code == 200
        assert free_link_resp.status_code == 200
        pro_token = pro_link_resp.json()["token"]
        free_token = free_link_resp.json()["token"]

        # Verify live LightGBM + SHAP online inference + Prometheus metrics in same app lifespan.
        pred_resp = client.post(
            "/v1/predict/distress",
            json={
                "ticker": "WSKT",
                "features": {
                    "is_banking_sector": False,
                    "annualized_eps": -90.0,
                    "per_ttm": -4.0,
                    "pbv": 0.45,
                    "roe_pct": -15.0,
                    "der": 6.2,
                    "leverage_assets_ratio": 0.95,
                    "equity_to_assets_ratio": 0.05,
                    "rev_growth_yoy_pct": -30.0,
                    "net_inc_growth_yoy_pct": -65.0,
                    "dividend_yield_pct": 0.0,
                    "dividend_streak_3y": 0,
                    "accruals_ratio": 0.21,
                    "altman_z_score": 1.05,
                    "beneish_m_score": -0.95,
                    "short_term_debt_pressure": 12.5,
                    "altman_z_sector_pct": 8.0,
                    "roe_sector_pct": 7.0,
                    "der_sector_pct": 95.0,
                    "accruals_sector_pct": 94.0,
                    "beneish_m_sector_pct": 92.0,
                },
            },
        )
        assert pred_resp.status_code == 200
        pred = pred_resp.json()
        assert pred["risk_tier"] == "HIGH_RISK"
        assert pred["model_source"] == "local_bundle"
        assert len(pred["shap_top3_en"]) == 3
        assert len(pred["shap_top3_id"]) == 3

        metrics_resp = client.get("/metrics")
        assert metrics_resp.status_code == 200
        assert "arthala_api_active_model_info" in metrics_resp.text

    # 2. Both users claim their tokens through `@ArthalaIDBot /start <token>` (single-use check).
    worker_settings = WorkerSettings(APP_ENV="ci", WORKER_METRICS_PORT=0)
    commands = TelegramCommandService(settings=worker_settings, repo=store)

    async def _run_streaming_flow() -> None:
        pro_reply = await commands.handle_start(chat_id=9101, args=[pro_token])
        free_reply = await commands.handle_start(chat_id=9202, args=[free_token])
        assert "Arthala ID" in pro_reply
        assert "Arthala ID" in free_reply

        # Single-use replay of an already-claimed token must fail cleanly.
        replay_reply = await commands.handle_start(chat_id=9999, args=[pro_token])
        assert "already-used" in replay_reply.lower()

        # `/score BBCA` enforces PRO SHAP detail vs FREE tier badge gating.
        pro_score = await commands.handle_score(chat_id=9101, args=["BBCA"])
        free_score = await commands.handle_score(chat_id=9202, args=["BBCA"])
        assert "Altman Z-Score" in pro_score
        assert "Upgrade to Arthala ID Pro" in free_score

        # 3. Replay Producer publishes real serialized IDX ticks + demo anomaly into mocked Kafka.
        broker = _MockKafkaBroker()
        replay_settings = ReplaySettings(APP_ENV="ci", KAFKA_BOOTSTRAP_SERVERS="localhost:9092")
        replay_producer = HistoricalKafkaReplayProducer(
            settings=replay_settings,
            transport=broker,
        )
        bundle = FixtureReplaySourceReader(days=3).load_replay_inputs(["BBCA"])
        summary = await replay_producer.replay(
            bundle,
            tickers=["BBCA"],
            speed=0.0,
            loops=1,
            inject_demo_anomaly=True,
        )
        assert summary.ticks_published >= 1
        assert summary.disclosures_published >= 1
        assert summary.anomaly_candidates_published >= 1
        assert broker.started and broker.stopped

        # 4. Async Worker consumes every serialized Kafka record produced by `pipelines.replay`.
        tg = _FakeTelegramGateway()
        rules = AlertRuleEngine(price_spike_pct=5.0, volume_spike_ratio=2.5, dedup_ttl_seconds=3600)
        processor = WorkerEventProcessor(
            settings=worker_settings,
            repo=store,
            rule_engine=rules,
            sender=tg,
            audit_publisher=broker,
        )

        # Snapshot original replay records before `alerts.dispatch` audit records append to broker.
        incoming_records = list(broker.records)
        realtime_total = 0
        deferred_free_total = 0
        for rec in incoming_records:
            outcome = await processor.process_record(rec)
            realtime_total += outcome.realtime_sent
            deferred_free_total += outcome.deferred_free

        # PRO chat (9101) gets instant alerts; FREE chat (9202) gets 0 real-time pushes
        assert realtime_total >= 2
        assert deferred_free_total >= 2
        pro_msgs = [text for cid, text in tg.messages if cid == 9101]
        free_msgs = [text for cid, text in tg.messages if cid == 9202]
        assert len(pro_msgs) >= 2
        assert len(free_msgs) == 0

        # Audit events published to `alerts.dispatch`
        audit_records = [r for r in broker.records if r.topic == "alerts.dispatch"]
        assert len(audit_records) == realtime_total

        # 5. Simulate `user.subscription.updated` event upgrading FREE user -> PRO
        new_expiry = (datetime.now(tz=UTC) + timedelta(days=30)).isoformat()
        store.users[FREE_USER_ID]["plan_tier"] = "PRO"
        store.users[FREE_USER_ID]["pro_expires_at"] = datetime.fromisoformat(new_expiry)
        sub_payload = json.dumps(
            {
                "event_type": "user.subscription.updated",
                "user_id": FREE_USER_ID,
                "plan_tier": "PRO",
                "pro_expires_at": new_expiry,
                "external_tx_id": "mayar-sim-tx-001",
            }
        ).encode("utf-8")
        sub_outcome = await processor.process_record(
            IncomingKafkaRecord(
                topic=worker_settings.kafka_topic_subscriptions,
                key=FREE_USER_ID.encode("utf-8"),
                value=sub_payload,
            )
        )
        assert sub_outcome.status == "processed"
        assert sub_outcome.realtime_sent == 1

        # Upgraded user now receives welcome message + real-time alerts on fresh anomaly
        assert any(cid == 9202 and "Pro" in text for cid, text in tg.messages)
        fresh_tick = json.dumps(
            {
                "event_id": "post-upgrade-bbca-tick-01",
                "ticker": "BBCA",
                "trade_date": "2026-11-29",
                "close_price": 11100.0,
                "daily_change_pct": 7.4,
                "volume": 280_000_000,
                "volume_ratio": 4.8,
                "is_anomaly_candidate": True,
            }
        ).encode("utf-8")
        post_upgrade = await processor.process_record(
            IncomingKafkaRecord(
                topic=worker_settings.kafka_topic_ticks,
                key=b"BBCA",
                value=fresh_tick,
            )
        )
        assert post_upgrade.realtime_sent == 2
        assert post_upgrade.deferred_free == 0

    asyncio.run(_run_streaming_flow())


def test_run_worker_graceful_startup_and_shutdown_lifecycle() -> None:
    """Verify `run_worker` initializes DB, Telegram bot, Kafka consumer, and tears down cleanly."""
    call_order: list[str] = []

    mock_repo = MagicMock()
    mock_repo.open = AsyncMock(side_effect=lambda: call_order.append("repo.open"))
    mock_repo.close = AsyncMock(side_effect=lambda: call_order.append("repo.close"))

    mock_bot = MagicMock()
    mock_bot.start = AsyncMock(side_effect=lambda: call_order.append("bot.start"))
    mock_bot.stop = AsyncMock(side_effect=lambda: call_order.append("bot.stop"))

    async def _run_until_stopped(stop_event: asyncio.Event) -> None:
        call_order.append("consumer.run")
        stop_event.set()
        await stop_event.wait()

    mock_consumer = MagicMock()
    mock_consumer.start = AsyncMock(side_effect=lambda: call_order.append("consumer.start"))
    mock_consumer.run_until_stopped = AsyncMock(side_effect=_run_until_stopped)
    mock_consumer.stop = AsyncMock(side_effect=lambda: call_order.append("consumer.stop"))

    settings = WorkerSettings(APP_ENV="ci", WORKER_METRICS_PORT=0)
    stop_event = asyncio.Event()

    with (
        patch("apps.worker.worker.main.PostgresWorkerRepository", return_value=mock_repo),
        patch("apps.worker.worker.main.ArthalaTelegramBot", return_value=mock_bot),
        patch("apps.worker.worker.main.KafkaAlertConsumer", return_value=mock_consumer),
    ):
        asyncio.run(run_worker(settings=settings, stop_event=stop_event))

    assert call_order == [
        "repo.open",
        "bot.start",
        "consumer.start",
        "consumer.run",
        "consumer.stop",
        "bot.stop",
        "repo.close",
    ]
