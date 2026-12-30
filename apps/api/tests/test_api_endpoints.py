"""Offline unit & integration tests for Arthala ID FastAPI endpoints (Task 3.1)."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal

import joblib
import lightgbm as lgb
import numpy as np
import pandas as pd
from fastapi.testclient import TestClient

from apps.api.app.core.config import ApiSettings
from apps.api.app.core.db import (
    EmailAlreadyExistsError,
    PostgresApiRepository,
    normalize_ticker_symbol,
)
from apps.api.app.core.security import create_access_token, hash_password, verify_password
from apps.api.app.main import create_app
from apps.api.app.ml.model_loader import DistressInferenceService, OnlinePredictionResult
from apps.api.app.ml.shap_mapper import MODEL_FEATURE_COLUMNS

TEST_SIGNING_KEY = "unit-test-key-0000"
FREE_USER_ID = "11111111-1111-1111-1111-111111111111"
PRO_USER_ID = "22222222-2222-2222-2222-222222222222"


def _sample_shap(ticker: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if ticker == "WSKT":
        en = [
            {
                "feature": "altman_z_score",
                "label": "Altman Z-Score",
                "feature_value": 1.12,
                "formatted_value": "1.12",
                "shap_value": 1.25,
                "direction": "increases_risk",
                "impact_magnitude": "high",
                "reason": "Weak Altman Z-Score (1.12): elevated solvency pressure",
            },
            {
                "feature": "accruals_ratio",
                "label": "Accruals Ratio",
                "feature_value": 0.18,
                "formatted_value": "0.18",
                "shap_value": 0.64,
                "direction": "increases_risk",
                "impact_magnitude": "high",
                "reason": "High accruals ratio (0.18): earnings exceed operating cash flow",
            },
            {
                "feature": "short_term_debt_pressure",
                "label": "Short-Term Debt Pressure",
                "feature_value": 14.5,
                "formatted_value": "14.50x",
                "shap_value": 0.41,
                "direction": "increases_risk",
                "impact_magnitude": "medium",
                "reason": "Severe short-term debt pressure (14.50x)",
            },
        ]
        id_list = [{**d, "reason": f"[ID] {d['reason']}"} for d in en]
        return en, id_list

    en = [
        {
            "feature": "altman_z_score",
            "label": "Altman Z-Score",
            "feature_value": 7.25,
            "formatted_value": "7.25",
            "shap_value": -1.10,
            "direction": "reduces_risk",
            "impact_magnitude": "high",
            "reason": "Strong Altman Z-Score (7.25): comfortable solvency cushion",
        },
        {
            "feature": "roe_pct",
            "label": "Return on Equity (ROE)",
            "feature_value": 21.5,
            "formatted_value": "21.5%",
            "shap_value": -0.52,
            "direction": "reduces_risk",
            "impact_magnitude": "high",
            "reason": "Strong ROE (21.5%): durable capital profitability",
        },
        {
            "feature": "accruals_ratio",
            "label": "Accruals Ratio",
            "feature_value": -0.04,
            "formatted_value": "-0.04",
            "shap_value": -0.25,
            "direction": "reduces_risk",
            "impact_magnitude": "medium",
            "reason": "Healthy cash-flow quality (-0.04)",
        },
    ]
    id_list = [{**d, "reason": f"[ID] {d['reason']}"} for d in en]
    return en, id_list


class _FakeApiRepository:
    """In-memory async ``ApiRepositoryProtocol`` for deterministic FastAPI tests."""

    def __init__(self) -> None:
        self.db_ok: bool = True
        self.opened: bool = False
        self.closed: bool = False
        self.api_keys: dict[str, dict[str, Any]] = {}
        self.api_usage_daily: dict[tuple[str, date, str], dict[str, Any]] = {}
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
                "ttm_eps": 430.0,
                "per_ttm": 23.84,
                "pbv": 4.95,
                "roe_pct": 21.5,
                "der": 4.85,
                "rev_growth_yoy_pct": 11.2,
                "net_inc_growth_yoy_pct": 13.4,
                "dividend_yield_pct": 2.95,
                "altman_z_score": 7.25,
                "beneish_m_score": -2.75,
                "distress_prob": 0.0412,
                "risk_tier": "SAFE",
                "shap_top3_en": _sample_shap("BBCA")[0],
                "shap_top3_id": _sample_shap("BBCA")[1],
                "model_version": "arthala-distress-lgbm-v3",
                "updated_at": datetime(2026, 11, 28, 12, 0, tzinfo=UTC),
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
                "close_price": 4650.0,
                "daily_change_pct": 0.85,
                "volume": 120_000_000,
                "market_cap_idr": 704_000_000_000_000.0,
                "ttm_eps": 405.0,
                "per_ttm": 11.48,
                "pbv": 2.15,
                "roe_pct": 19.2,
                "der": 5.10,
                "rev_growth_yoy_pct": 8.4,
                "net_inc_growth_yoy_pct": 6.1,
                "dividend_yield_pct": 6.85,
                "altman_z_score": 6.60,
                "beneish_m_score": -2.60,
                "distress_prob": 0.0680,
                "risk_tier": "SAFE",
                "shap_top3_en": _sample_shap("BBCA")[0],
                "shap_top3_id": _sample_shap("BBCA")[1],
                "model_version": "arthala-distress-lgbm-v3",
                "updated_at": datetime(2026, 11, 28, 12, 0, tzinfo=UTC),
            },
            "ASII": {
                "ticker": "ASII",
                "company_name": "PT Astra International Tbk",
                "sector": "Industrials",
                "sub_sector": "Multi-sector Holdings",
                "listing_board": "Main",
                "special_notations": [],
                "is_active": True,
                "as_of_date": date(2026, 11, 28),
                "close_price": 5100.0,
                "daily_change_pct": -0.45,
                "volume": 38_000_000,
                "market_cap_idr": 206_000_000_000_000.0,
                "ttm_eps": 820.0,
                "per_ttm": 6.22,
                "pbv": 0.98,
                "roe_pct": 16.4,
                "der": 0.82,
                "rev_growth_yoy_pct": 5.1,
                "net_inc_growth_yoy_pct": 4.2,
                "dividend_yield_pct": 8.20,
                "altman_z_score": 6.10,
                "beneish_m_score": -2.50,
                "distress_prob": 0.1120,
                "risk_tier": "SAFE",
                "shap_top3_en": _sample_shap("BBCA")[0],
                "shap_top3_id": _sample_shap("BBCA")[1],
                "model_version": "arthala-distress-lgbm-v3",
                "updated_at": datetime(2026, 11, 28, 12, 0, tzinfo=UTC),
            },
            "TLKM": {
                "ticker": "TLKM",
                "company_name": "PT Telkom Indonesia (Persero) Tbk",
                "sector": "Infrastructures",
                "sub_sector": "Telecommunication",
                "listing_board": "Main",
                "special_notations": [],
                "is_active": True,
                "as_of_date": date(2026, 11, 28),
                "close_price": 2980.0,
                "daily_change_pct": 0.34,
                "volume": 85_000_000,
                "market_cap_idr": 295_000_000_000_000.0,
                "ttm_eps": 245.0,
                "per_ttm": 12.16,
                "pbv": 2.05,
                "roe_pct": 17.0,
                "der": 0.88,
                "rev_growth_yoy_pct": 3.5,
                "net_inc_growth_yoy_pct": 2.1,
                "dividend_yield_pct": 5.90,
                "altman_z_score": 5.80,
                "beneish_m_score": -2.42,
                "distress_prob": 0.1450,
                "risk_tier": "SAFE",
                "shap_top3_en": _sample_shap("BBCA")[0],
                "shap_top3_id": _sample_shap("BBCA")[1],
                "model_version": "arthala-distress-lgbm-v3",
                "updated_at": datetime(2026, 11, 28, 12, 0, tzinfo=UTC),
            },
            "UNVR": {
                "ticker": "UNVR",
                "company_name": "PT Unilever Indonesia Tbk",
                "sector": "Consumer Non-Cyclicals",
                "sub_sector": "Personal Care",
                "listing_board": "Main",
                "special_notations": [],
                "is_active": True,
                "as_of_date": date(2026, 11, 28),
                "close_price": 1820.0,
                "daily_change_pct": -1.10,
                "volume": 24_000_000,
                "market_cap_idr": 69_000_000_000_000.0,
                "ttm_eps": 115.0,
                "per_ttm": 15.83,
                "pbv": 19.50,
                "roe_pct": 105.0,
                "der": 3.20,
                "rev_growth_yoy_pct": -6.5,
                "net_inc_growth_yoy_pct": -14.2,
                "dividend_yield_pct": 4.90,
                "altman_z_score": 2.40,
                "beneish_m_score": -1.95,
                "distress_prob": 0.3650,
                "risk_tier": "WATCH",
                "shap_top3_en": _sample_shap("BBCA")[0],
                "shap_top3_id": _sample_shap("BBCA")[1],
                "model_version": "arthala-distress-lgbm-v3",
                "updated_at": datetime(2026, 11, 28, 12, 0, tzinfo=UTC),
            },
            "WSKT": {
                "ticker": "WSKT",
                "company_name": "PT Waskita Karya (Persero) Tbk",
                "sector": "Infrastructures",
                "sub_sector": "Heavy Constructions",
                "listing_board": "Watchlist",
                "special_notations": ["E", "L", "X"],
                "is_active": True,
                "as_of_date": date(2026, 11, 28),
                "close_price": 202.0,
                "daily_change_pct": -4.72,
                "volume": 95_000_000,
                "market_cap_idr": 5_800_000_000_000.0,
                "ttm_eps": -135.0,
                "per_ttm": -1.50,
                "pbv": -0.85,
                "roe_pct": -42.5,
                "der": -6.80,
                "rev_growth_yoy_pct": -31.0,
                "net_inc_growth_yoy_pct": -78.0,
                "dividend_yield_pct": 0.0,
                "altman_z_score": 1.12,
                "beneish_m_score": -0.92,
                "distress_prob": 0.8920,
                "risk_tier": "HIGH_RISK",
                "shap_top3_en": json.dumps(_sample_shap("WSKT")[0]),
                "shap_top3_id": json.dumps(_sample_shap("WSKT")[1]),
                "model_version": "arthala-distress-lgbm-v3",
                "updated_at": datetime(2026, 11, 28, 12, 0, tzinfo=UTC),
            },
        }
        self.financials: dict[str, list[dict[str, Any]]] = {
            "BBCA": [
                {
                    "ticker": "BBCA",
                    "fiscal_year": 2026,
                    "fiscal_quarter": 2,
                    "revenue_idr": 52_000_000_000_000.0,
                    "net_income_idr": 26_500_000_000_000.0,
                    "operating_cf_idr": 31_000_000_000_000.0,
                    "total_assets_idr": 1_420_000_000_000_000.0,
                    "total_liabilities_idr": 1_170_000_000_000_000.0,
                    "total_equity_idr": 250_000_000_000_000.0,
                    "short_term_debt_idr": 12_000_000_000_000.0,
                    "cash_and_equivalents_idr": 90_000_000_000_000.0,
                    "eps": 215.0,
                    "filing_date": date(2026, 7, 29),
                },
                {
                    "ticker": "BBCA",
                    "fiscal_year": 2026,
                    "fiscal_quarter": 3,
                    "revenue_idr": 79_000_000_000_000.0,
                    "net_income_idr": 41_000_000_000_000.0,
                    "operating_cf_idr": 47_500_000_000_000.0,
                    "total_assets_idr": 1_450_000_000_000_000.0,
                    "total_liabilities_idr": 1_190_000_000_000_000.0,
                    "total_equity_idr": 260_000_000_000_000.0,
                    "short_term_debt_idr": 11_000_000_000_000.0,
                    "cash_and_equivalents_idr": 95_000_000_000_000.0,
                    "eps": 332.0,
                    "filing_date": date(2026, 10, 28),
                },
            ],
            "ASII": [
                {
                    "ticker": "ASII",
                    "fiscal_year": 2026,
                    "fiscal_quarter": 3,
                    "revenue_idr": 245_000_000_000_000.0,
                    "net_income_idr": 25_000_000_000_000.0,
                    "operating_cf_idr": 26_000_000_000_000.0,
                    "total_assets_idr": 470_000_000_000_000.0,
                    "total_liabilities_idr": 220_000_000_000_000.0,
                    "total_equity_idr": 250_000_000_000_000.0,
                    "short_term_debt_idr": 64_000_000_000_000.0,
                    "cash_and_equivalents_idr": 47_500_000_000_000.0,
                    "eps": 544.0,
                    "filing_date": date(2026, 10, 30),
                }
            ],
            "WSKT": [
                {
                    "ticker": "WSKT",
                    "fiscal_year": 2026,
                    "fiscal_quarter": 3,
                    "revenue_idr": 6_200_000_000_000.0,
                    "net_income_idr": -3_100_000_000_000.0,
                    "operating_cf_idr": -2_200_000_000_000.0,
                    "total_assets_idr": 82_000_000_000_000.0,
                    "total_liabilities_idr": 88_000_000_000_000.0,
                    "total_equity_idr": -6_000_000_000_000.0,
                    "short_term_debt_idr": 19_000_000_000_000.0,
                    "cash_and_equivalents_idr": 1_100_000_000_000.0,
                    "eps": -108.0,
                    "filing_date": date(2026, 10, 28),
                }
            ],
        }
        self.prices: dict[str, list[dict[str, Any]]] = {
            "BBCA": [
                {
                    "trade_date": date(2026, 11, 27),
                    "open": 10100.0,
                    "high": 10200.0,
                    "low": 10050.0,
                    "close": 10125.0,
                    "volume": 58_000_000,
                    "daily_change_pct": 0.50,
                },
                {
                    "trade_date": date(2026, 11, 28),
                    "open": 10150.0,
                    "high": 10300.0,
                    "low": 10125.0,
                    "close": 10250.0,
                    "volume": 65_000_000,
                    "daily_change_pct": 1.25,
                },
            ],
            # WSKT intentionally empty to verify single-point latest fallback in router
            "WSKT": [],
        }
        self.dividends: list[dict[str, Any]] = [
            {
                "id": 1,
                "ticker": "BBCA",
                "fiscal_year": 2026,
                "dividend_per_share": 50.0,
                "currency": "IDR",
                "cum_date": date(2026, 11, 20),
                "ex_date": date(2026, 11, 21),
                "recording_date": date(2026, 11, 24),
                "payment_date": date(2026, 12, 11),
                "payout_ratio_pct": 62.5,
                "dividend_safety_tier": None,
            },
            {
                "id": 2,
                "ticker": "BBRI",
                "fiscal_year": 2026,
                "dividend_per_share": 135.0,
                "currency": "IDR",
                "cum_date": date(2027, 1, 15),
                "ex_date": date(2027, 1, 16),
                "recording_date": date(2027, 1, 19),
                "payment_date": date(2027, 2, 2),
                "payout_ratio_pct": 80.0,
                "dividend_safety_tier": "SAFE",
            },
        ]
        self.users: dict[str, dict[str, Any]] = {
            FREE_USER_ID: {
                "id": FREE_USER_ID,
                "email": "free.investor@arthala.id",
                "full_name": "Free Investor",
                "preferred_lang": "en",
                "telegram_chat_id": None,
                "telegram_link_token": None,
                "plan_tier": "FREE",
                "pro_expires_at": None,
            },
            PRO_USER_ID: {
                "id": PRO_USER_ID,
                "email": "pro.investor@arthala.id",
                "full_name": "Pro Investor",
                "preferred_lang": "id",
                "telegram_chat_id": 99887766,
                "telegram_link_token": None,
                "plan_tier": "PRO",
                "pro_expires_at": datetime.now(tz=UTC) + timedelta(days=30),
            },
        }
        self.watchlists: dict[tuple[str, str], dict[str, Any]] = {}
        self.pipelines: list[dict[str, Any]] = [
            {
                "run_id": "run-sync-1",
                "pipeline_name": "gold_to_neon_sync",
                "status": "SUCCESS",
                "rows_processed": 120,
                "rows_quarantined": 2,
                "watermark_value": "2026-11-28",
                "drift_detected": False,
                "started_at": datetime(2026, 11, 28, 11, 30, tzinfo=UTC),
                "finished_at": datetime(2026, 11, 28, 11, 32, tzinfo=UTC),
            },
            {
                "run_id": "run-drift-1",
                "pipeline_name": "ml_drift_monitor",
                "status": "SUCCESS",
                "rows_processed": 16,
                "rows_quarantined": 0,
                "watermark_value": "2026-10-28|drift=false|share=0.048",
                "drift_detected": False,
                "started_at": datetime(2026, 11, 28, 20, 0, tzinfo=UTC),
                "finished_at": datetime(2026, 11, 28, 20, 1, tzinfo=UTC),
            },
        ]

    async def open(self) -> None:
        self.opened = True

    async def close(self) -> None:
        self.closed = True

    async def ping(self) -> bool:
        return self.db_ok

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
        rows = [r for r in self.tickers.values() if r.get("is_active", True)]
        if q and q.strip():
            ql = q.strip().lower()
            rows = [r for r in rows if ql in r["ticker"].lower() or ql in r["company_name"].lower()]
        if sector:
            rows = [r for r in rows if r["sector"] == sector]
        if risk_tier:
            rows = [r for r in rows if r["risk_tier"] == risk_tier]
        if min_per is not None:
            rows = [r for r in rows if r["per_ttm"] is not None and r["per_ttm"] >= min_per]
        if max_per is not None:
            rows = [r for r in rows if r["per_ttm"] is not None and r["per_ttm"] <= max_per]
        if min_pbv is not None:
            rows = [r for r in rows if r["pbv"] is not None and r["pbv"] >= min_pbv]
        if max_pbv is not None:
            rows = [r for r in rows if r["pbv"] is not None and r["pbv"] <= max_pbv]
        if min_roe is not None:
            rows = [r for r in rows if r["roe_pct"] is not None and r["roe_pct"] >= min_roe]
        if max_der is not None:
            rows = [r for r in rows if r["der"] is not None and r["der"] <= max_der]
        if min_dividend_yield is not None:
            rows = [
                r
                for r in rows
                if r["dividend_yield_pct"] is not None
                and r["dividend_yield_pct"] >= min_dividend_yield
            ]
        if only_fca is True:
            rows = [
                r for r in rows if bool(r["special_notations"]) or r["listing_board"] == "Watchlist"
            ]
        elif only_fca is False:
            rows = [
                r for r in rows if not r["special_notations"] and r["listing_board"] != "Watchlist"
            ]

        reverse = sort_dir == "desc"
        rows.sort(key=lambda r: (r.get(sort_by) is None, r.get(sort_by) or 0), reverse=reverse)
        total = len(rows)
        offset = (page - 1) * page_size
        sectors = sorted({str(r["sector"]) for r in self.tickers.values() if r.get("sector")})
        return rows[offset : offset + page_size], total, sectors

    async def get_ticker_profile_and_latest(self, ticker: str) -> dict[str, Any] | None:
        row = self.tickers.get(ticker)
        return dict(row) if row is not None else None

    async def get_quarterly_financials(
        self,
        ticker: str,
        *,
        limit: int = 12,
    ) -> list[dict[str, Any]]:
        return list(self.financials.get(ticker, []))[-limit:]

    async def get_online_inference_context(
        self,
        ticker: str,
        *,
        as_of_date: date | None = None,
    ) -> dict[str, Any]:
        target = self.tickers.get(ticker)
        if target is None:
            return {
                "dividend_streak_3y": 0,
                "altman_z_sector_pct": None,
                "roe_sector_pct": None,
                "der_sector_pct": None,
                "accruals_sector_pct": None,
                "beneish_m_sector_pct": None,
            }

        sector = str(target.get("sector") or "Unclassified")
        peers = [
            row
            for row in self.tickers.values()
            if row.get("is_active", True) and str(row.get("sector") or "Unclassified") == sector
        ]

        def _peer_lev_accruals(sym: str) -> tuple[float | None, float | None]:
            fins = self.financials.get(sym, [])
            if not fins:
                return None, None
            fin = fins[-1]
            assets = float(fin["total_assets_idr"]) if fin.get("total_assets_idr") else 0.0
            if assets <= 0.0:
                return None, None
            liab = fin.get("total_liabilities_idr")
            ni = fin.get("net_income_idr")
            ocf = fin.get("operating_cf_idr")
            fq = max(1, int(fin.get("fiscal_quarter") or 4))
            lev = float(liab) / assets if liab is not None else None
            acc = (
                max(-10.0, min(10.0, ((float(ni) - float(ocf)) * (4.0 / fq)) / assets))
                if ni is not None and ocf is not None
                else None
            )
            return lev, acc

        def _cume_pct(values: dict[str, float | None], sym: str) -> float | None:
            t_val = values.get(sym)
            if t_val is None:
                return None
            non_null = [v for v in values.values() if v is not None]
            if not non_null:
                return None
            le_cnt = sum(1 for v in non_null if v <= t_val)
            return round((le_cnt / len(non_null)) * 100.0, 2)

        altman_map = {
            r["ticker"]: float(r["altman_z_score"]) if r.get("altman_z_score") is not None else None
            for r in peers
        }
        roe_map = {
            r["ticker"]: float(r["roe_pct"]) if r.get("roe_pct") is not None else None
            for r in peers
        }
        beneish_map = {
            r["ticker"]: float(r["beneish_m_score"])
            if r.get("beneish_m_score") is not None
            else None
            for r in peers
        }
        lev_map: dict[str, float | None] = {}
        acc_map: dict[str, float | None] = {}
        for r in peers:
            sym = r["ticker"]
            lev_val, acc_val = _peer_lev_accruals(sym)
            lev_map[sym] = lev_val
            acc_map[sym] = acc_val

        ref = as_of_date or date.today()
        cutoff = ref - timedelta(days=1096)
        div_years = {
            d["cum_date"].year
            for d in self.dividends
            if d["ticker"] == ticker
            and float(d.get("dividend_per_share") or 0.0) > 0.0
            and cutoff < d["cum_date"] <= ref
        }
        return {
            "dividend_streak_3y": min(3, len(div_years)),
            "altman_z_sector_pct": _cume_pct(altman_map, ticker),
            "roe_sector_pct": _cume_pct(roe_map, ticker),
            "der_sector_pct": _cume_pct(lev_map, ticker),
            "accruals_sector_pct": _cume_pct(acc_map, ticker),
            "beneish_m_sector_pct": _cume_pct(beneish_map, ticker),
        }

    async def get_ticker_dividends(
        self,
        ticker: str,
        *,
        limit: int = 12,
    ) -> list[dict[str, Any]]:
        matched = [d for d in self.dividends if d["ticker"] == ticker]
        matched.sort(key=lambda d: d["cum_date"], reverse=True)
        return matched[:limit]

    async def get_price_series(self, ticker: str, *, days: int = 180) -> list[dict[str, Any]]:
        return list(self.prices.get(ticker, []))[-days:]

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
        rows: list[dict[str, Any]] = []
        today = date.today()
        tkr_norm = normalize_ticker_symbol(ticker) if ticker else None
        for d in self.dividends:
            if upcoming_only and d["cum_date"] < today:
                continue
            if from_date and d["cum_date"] < from_date:
                continue
            if to_date and d["cum_date"] > to_date:
                continue
            if tkr_norm and d["ticker"] != tkr_norm:
                continue
            t_info = self.tickers[d["ticker"]]
            rows.append(
                {
                    **d,
                    "company_name": t_info["company_name"],
                    "sector": t_info["sector"],
                    "close_price": t_info["close_price"],
                    "dividend_yield_pct": t_info["dividend_yield_pct"],
                    "risk_tier": t_info["risk_tier"],
                }
            )
        rows.sort(key=lambda r: (r["cum_date"], r["ticker"]), reverse=True)
        total = len(rows)
        offset = (page - 1) * page_size
        return rows[offset : offset + page_size], total

    async def get_user_by_id(self, user_id: str) -> dict[str, Any] | None:
        row = self.users.get(user_id)
        return dict(row) if row is not None else None

    async def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        normalized = email.strip().lower()
        for row in self.users.values():
            if str(row.get("email", "")).strip().lower() == normalized:
                return dict(row)
        return None

    async def create_user(
        self,
        *,
        email: str,
        password_hash: str,
        full_name: str | None = None,
        preferred_lang: Literal["en", "id"] = "en",
    ) -> dict[str, Any]:
        normalized = email.strip().lower()
        if await self.get_user_by_email(normalized) is not None:
            raise EmailAlreadyExistsError(normalized)
        user_id = str(uuid.uuid4())
        clean_name = full_name.strip() if full_name and full_name.strip() else None
        row: dict[str, Any] = {
            "id": user_id,
            "email": normalized,
            "password_hash": password_hash,
            "full_name": clean_name,
            "preferred_lang": preferred_lang,
            "telegram_chat_id": None,
            "telegram_link_token": None,
            "plan_tier": "FREE",
            "pro_expires_at": None,
        }
        self.users[user_id] = row
        return dict(row)

    async def get_watchlist(self, user_id: str) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        for (uid, tkr), prefs in self.watchlists.items():
            if uid != user_id:
                continue
            t_info = self.tickers[tkr]
            items.append(
                {
                    "ticker": tkr,
                    "company_name": t_info["company_name"],
                    "sector": t_info["sector"],
                    **prefs,
                    "as_of_date": t_info["as_of_date"],
                    "close_price": t_info["close_price"],
                    "daily_change_pct": t_info["daily_change_pct"],
                    "dividend_yield_pct": t_info["dividend_yield_pct"],
                    "distress_prob": t_info["distress_prob"],
                    "risk_tier": t_info["risk_tier"],
                }
            )
        return sorted(items, key=lambda x: x["ticker"])

    async def ticker_exists(self, ticker: str) -> bool:
        return ticker in self.tickers

    async def is_ticker_in_watchlist(self, user_id: str, ticker: str) -> bool:
        return (user_id, ticker) in self.watchlists

    async def count_watchlist(self, user_id: str) -> int:
        return sum(1 for uid, _ in self.watchlists if uid == user_id)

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
        self.watchlists[(user_id, ticker)] = {
            "alert_on_disclosure": alert_on_disclosure,
            "alert_on_anomaly": alert_on_anomaly,
            "alert_on_dividend": alert_on_dividend,
            "alert_on_risk_shift": alert_on_risk_shift,
            "created_at": datetime.now(tz=UTC),
        }
        t_info = self.tickers[ticker]
        return {
            "ticker": ticker,
            "company_name": t_info["company_name"],
            "sector": t_info["sector"],
            **self.watchlists[(user_id, ticker)],
            "as_of_date": t_info["as_of_date"],
            "close_price": t_info["close_price"],
            "daily_change_pct": t_info["daily_change_pct"],
            "dividend_yield_pct": t_info["dividend_yield_pct"],
            "distress_prob": t_info["distress_prob"],
            "risk_tier": t_info["risk_tier"],
        }

    async def delete_watchlist_item(self, *, user_id: str, ticker: str) -> bool:
        return self.watchlists.pop((user_id, ticker), None) is not None

    async def set_telegram_link_token(self, *, user_id: str, token: str) -> None:
        self.users[user_id]["telegram_link_token"] = token

    async def get_system_status_snapshot(self) -> dict[str, Any]:
        return {
            "pipelines": list(self.pipelines),
            "total_rows_quarantined_recent": sum(
                int(p.get("rows_quarantined") or 0) for p in self.pipelines
            ),
            "tickers_tracked": len(self.tickers),
            "latest_screener_as_of": date(2026, 11, 28),
            "screener_model_version": "arthala-distress-lgbm-v3",
        }

    # --- v2 Pro Developer API Tier (Task 6.4) --------------------------------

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
        today = datetime.now(tz=UTC).date()
        results: list[dict[str, Any]] = []
        for row in self.api_keys.values():
            if row["user_id"] != user_id:
                continue
            kid = row["id"]
            today_req = sum(
                int(u["request_count"])
                for (u_kid, u_date, _), u in self.api_usage_daily.items()
                if u_kid == kid and u_date == today
            )
            total_req = sum(
                int(u["request_count"])
                for (u_kid, _, _), u in self.api_usage_daily.items()
                if u_kid == kid
            )
            results.append({**row, "requests_today": today_req, "total_requests": total_req})
        results.sort(key=lambda r: (not bool(r["is_active"]), -r["created_at"].timestamp()))
        return results

    async def count_active_api_keys(self, user_id: str) -> int:
        now = datetime.now(tz=UTC)
        count = 0
        for row in self.api_keys.values():
            if row["user_id"] != user_id or not row["is_active"] or row["revoked_at"] is not None:
                continue
            exp = row.get("expires_at")
            if exp is not None and exp <= now:
                continue
            count += 1
        return count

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
        bucket_key = (api_key_id, usage_date, endpoint_group)
        entry = self.api_usage_daily.setdefault(
            bucket_key,
            {
                "api_key_id": api_key_id,
                "usage_date": usage_date,
                "endpoint_group": endpoint_group,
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
        if api_key_id in self.api_keys:
            self.api_keys[api_key_id]["last_used_at"] = datetime.now(tz=UTC)

    async def get_developer_usage_summary(
        self,
        *,
        user_id: str,
        days: int = 14,
    ) -> dict[str, Any]:
        bounded_days = max(1, min(90, days))
        today = datetime.now(tz=UTC).date()
        start_date = today - timedelta(days=bounded_days - 1)
        owned_ids = {kid for kid, row in self.api_keys.items() if row["user_id"] == user_id}

        daily_agg: dict[date, dict[str, Any]] = {}
        endpoint_agg: dict[str, dict[str, Any]] = {}
        requests_today = 0

        for (kid, u_date, ep), u in self.api_usage_daily.items():
            if kid not in owned_ids or u_date < start_date:
                continue
            if u_date == today:
                requests_today += int(u["request_count"])
            d_row = daily_agg.setdefault(
                u_date,
                {
                    "usage_date": u_date,
                    "request_count": 0,
                    "error_count": 0,
                    "rate_limited_count": 0,
                    "total_latency_ms": 0.0,
                },
            )
            d_row["request_count"] += int(u["request_count"])
            d_row["error_count"] += int(u["error_count"])
            d_row["rate_limited_count"] += int(u["rate_limited_count"])
            d_row["total_latency_ms"] += float(u["total_latency_ms"])

            e_row = endpoint_agg.setdefault(
                ep,
                {
                    "endpoint_group": ep,
                    "request_count": 0,
                    "error_count": 0,
                    "rate_limited_count": 0,
                    "total_latency_ms": 0.0,
                },
            )
            e_row["request_count"] += int(u["request_count"])
            e_row["error_count"] += int(u["error_count"])
            e_row["rate_limited_count"] += int(u["rate_limited_count"])
            e_row["total_latency_ms"] += float(u["total_latency_ms"])

        return {
            "days": bounded_days,
            "requests_today": requests_today,
            "daily": [daily_agg[d] for d in sorted(daily_agg)],
            "by_endpoint": sorted(
                endpoint_agg.values(),
                key=lambda x: (-int(x["request_count"]), str(x["endpoint_group"])),
            ),
        }


def _create_trained_bundle_file(path: Path) -> Path:
    """Train a tiny deterministic LightGBM classifier and dump ``model_bundle.joblib``."""
    rng = np.random.default_rng(42)
    rows: list[dict[str, float]] = []
    labels: list[int] = []
    for i in range(60):
        distressed = i >= 42
        rows.append(
            {
                "is_banking_sector": 1.0 if (not distressed and i % 3 == 0) else 0.0,
                "annualized_eps": float(-80.0 - rng.uniform(0, 40) if distressed else 320.0),
                "per_ttm": float(-3.0 if distressed else 14.0 + rng.uniform(0, 6)),
                "pbv": float(-1.2 if distressed else 2.2 + rng.uniform(0, 1.5)),
                "roe_pct": float(-25.0 if distressed else 18.0 + rng.uniform(0, 5)),
                "der": float(6.5 if distressed else 1.2 + rng.uniform(0, 2)),
                "leverage_assets_ratio": float(0.95 if distressed else 0.50),
                "equity_to_assets_ratio": float(0.05 if distressed else 0.50),
                "rev_growth_yoy_pct": float(-25.0 if distressed else 9.0),
                "net_inc_growth_yoy_pct": float(-70.0 if distressed else 11.0),
                "dividend_yield_pct": float(0.0 if distressed else 4.5),
                "dividend_streak_3y": float(0.0 if distressed else 3.0),
                "accruals_ratio": float(0.20 + rng.uniform(0, 0.05) if distressed else -0.04),
                "altman_z_score": float(1.0 + rng.uniform(0, 0.4) if distressed else 6.8),
                "beneish_m_score": float(-0.9 + rng.uniform(0, 0.3) if distressed else -2.6),
                "short_term_debt_pressure": float(14.0 if distressed else 0.3),
                "altman_z_sector_pct": float(10.0 if distressed else 82.0),
                "roe_sector_pct": float(8.0 if distressed else 80.0),
                "der_sector_pct": float(95.0 if distressed else 35.0),
                "accruals_sector_pct": float(92.0 if distressed else 22.0),
                "beneish_m_sector_pct": float(90.0 if distressed else 20.0),
            }
        )
        labels.append(1 if distressed else 0)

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
        "run_id": "test-run-v3",
    }
    joblib.dump(bundle, path, compress=3)
    return path


def _build_test_client(
    tmp_path: Path,
    *,
    with_bundle: bool = True,
) -> tuple[TestClient, _FakeApiRepository]:
    bundle_str = ""
    if with_bundle:
        bundle_str = str(_create_trained_bundle_file(tmp_path / "model_bundle.joblib"))

    settings = ApiSettings(
        APP_ENV="ci",
        API_JWT_SECRET=TEST_SIGNING_KEY,
        API_MODEL_BUNDLE_PATH=bundle_str,
        API_LOAD_MODEL_FROM_S3=False,
    )
    repo = _FakeApiRepository()
    inference = DistressInferenceService(settings)
    app = create_app(settings=settings, repo=repo, inference=inference)
    return TestClient(app), repo


def test_health_metrics_and_status_endpoints(tmp_path: Path) -> None:
    """Verify /health (200 & 503), /metrics Prometheus output, and /v1/status observability."""
    client, repo = _build_test_client(tmp_path, with_bundle=True)
    with client:
        assert repo.opened is True

        # Healthy probe with correlation ID echo
        r_ok = client.get("/health", headers={"X-Request-ID": "req-health-01"})
        assert r_ok.status_code == 200
        assert r_ok.headers["X-Request-ID"] == "req-health-01"
        body = r_ok.json()
        assert body["status"] == "ok"
        assert body["product"] == "Arthala ID"
        assert body["author"] == "Robit Al Hazmi"
        assert body["database"] == "ok"
        assert body["ml_model_loaded"] is True
        assert body["active_model_version"] == "arthala-distress-lgbm-v3"
        assert body["model_source"] == "local_bundle"

        # Status endpoint reflects pipelines, quarantine count, model version, and drift badge
        r_status = client.get("/v1/status")
        assert r_status.status_code == 200
        st = r_status.json()
        assert st["overall_status"] == "healthy"
        assert st["tickers_tracked"] == 6
        assert st["total_rows_quarantined_recent"] == 2
        assert st["drift_detected"] is False
        assert st["active_model_version"] == "arthala-distress-lgbm-v3"
        assert len(st["pipelines"]) == 2

        # Simulate Evidently drift breach -> /v1/status reports drift_detected=True
        repo.pipelines[1]["drift_detected"] = True
        r_drift = client.get("/v1/status")
        assert r_drift.status_code == 200
        assert r_drift.json()["drift_detected"] is True

        # Prometheus /metrics endpoint exposes custom & HTTP metrics
        r_metrics = client.get("/metrics")
        assert r_metrics.status_code == 200
        metrics_txt = r_metrics.text
        assert "arthala_api_active_model_info" in metrics_txt
        assert "arthala_api_quarantine_rows_latest" in metrics_txt
        assert "arthala_api_drift_detected 1.0" in metrics_txt

        # Degraded DB probe returns 503 on /health and degraded on /v1/status
        repo.db_ok = False
        r_deg = client.get("/health")
        assert r_deg.status_code == 503
        assert r_deg.json()["status"] == "degraded"
        assert client.get("/v1/status").json()["overall_status"] == "degraded"

    assert repo.closed is True


def test_screener_ticker_deep_dive_and_dividend_calendar(tmp_path: Path) -> None:
    """Verify /v1/screener filters/sorts/pagination, /v1/tickers/{symbol}, and dividends."""
    client, _repo = _build_test_client(tmp_path, with_bundle=True)
    with client:
        # Screener pagination & default market_cap_idr desc ordering
        r_scr = client.get("/v1/screener?page=1&page_size=2")
        assert r_scr.status_code == 200
        scr = r_scr.json()
        assert scr["total"] == 6
        assert scr["total_pages"] == 3
        assert [item["ticker"] for item in scr["items"]] == ["BBCA", "BBRI"]
        assert "Financials" in scr["sectors"]

        # Screener risk_tier & FCA filters + dividend yield sorting
        r_high = client.get("/v1/screener?risk_tier=HIGH_RISK&only_fca=true")
        assert r_high.status_code == 200
        assert [item["ticker"] for item in r_high.json()["items"]] == ["WSKT"]

        r_div_sort = client.get(
            "/v1/screener?min_dividend_yield=5.0&sort_by=dividend_yield_pct&sort_dir=desc"
        )
        assert r_div_sort.status_code == 200
        assert [item["ticker"] for item in r_div_sort.json()["items"]] == ["ASII", "BBRI", "TLKM"]

        # Invalid sort column blocked by allow-list validation
        assert client.get("/v1/screener?sort_by=drop_table").status_code == 422

        # Ticker deep-dive with .JK normalization & banking awareness
        r_bbca = client.get("/v1/tickers/bbca.jk")
        assert r_bbca.status_code == 200
        bbca = r_bbca.json()
        assert bbca["profile"]["ticker"] == "BBCA"
        assert bbca["profile"]["is_banking_sector"] is True
        assert len(bbca["price_series"]) == 2
        assert len(bbca["quarterly_financials"]) == 2
        assert len(bbca["shap_top3_en"]) == 3
        assert len(bbca["shap_top3_id"]) == 3
        assert len(bbca["dividends"]) == 1

        # Ticker with JSON-encoded SHAP strings & empty S3 price series synthesizes 1-point bar
        r_wskt = client.get("/v1/tickers/WSKT")
        assert r_wskt.status_code == 200
        wskt = r_wskt.json()
        assert wskt["profile"]["is_banking_sector"] is False
        assert len(wskt["price_series"]) == 1
        assert wskt["price_series"][0]["close"] == 202.0
        assert len(wskt["shap_top3_en"]) == 3
        assert wskt["shap_top3_en"][0]["direction"] == "increases_risk"

        # Unknown ticker -> 404
        assert client.get("/v1/tickers/NOPE").status_code == 404

        # Dividend calendar filters
        r_cal = client.get("/v1/dividends/calendar?ticker=bbri.jk")
        assert r_cal.status_code == 200
        cal = r_cal.json()
        assert cal["total"] == 1
        assert cal["items"][0]["ticker"] == "BBRI"
        assert cal["items"][0]["dividend_per_share"] == 135.0

        r_up = client.get("/v1/dividends/calendar?upcoming_only=true")
        assert r_up.status_code == 200
        assert [i["ticker"] for i in r_up.json()["items"]] == ["BBRI"]


def test_live_distress_prediction_ml_and_fallback_modes(tmp_path: Path) -> None:
    """Verify live POST /v1/predict/distress with real LightGBM+SHAP and heuristic fallback."""
    client, _repo = _build_test_client(tmp_path, with_bundle=True)
    with client:
        # Live explicit feature scoring: distressed corporate vs healthy bank
        r_wskt = client.post(
            "/v1/predict/distress",
            json={
                "ticker": "WSKT",
                "features": {
                    "is_banking_sector": False,
                    "annualized_eps": -120.0,
                    "per_ttm": -2.0,
                    "pbv": -1.1,
                    "roe_pct": -38.0,
                    "der": 7.5,
                    "leverage_assets_ratio": 0.96,
                    "equity_to_assets_ratio": 0.04,
                    "rev_growth_yoy_pct": -30.0,
                    "net_inc_growth_yoy_pct": -75.0,
                    "dividend_yield_pct": 0.0,
                    "dividend_streak_3y": 0,
                    "accruals_ratio": 0.22,
                    "altman_z_score": 1.05,
                    "beneish_m_score": -0.85,
                    "short_term_debt_pressure": 15.0,
                    "altman_z_sector_pct": 9.0,
                    "roe_sector_pct": 7.0,
                    "der_sector_pct": 96.0,
                    "accruals_sector_pct": 93.0,
                    "beneish_m_sector_pct": 91.0,
                },
            },
        )
        assert r_wskt.status_code == 200
        wskt_pred = r_wskt.json()
        assert wskt_pred["model_source"] == "local_bundle"
        assert wskt_pred["model_version"] == "arthala-distress-lgbm-v3"
        assert wskt_pred["risk_tier"] == "HIGH_RISK"
        assert len(wskt_pred["shap_top3_en"]) == 3
        assert len(wskt_pred["shap_top3_id"]) == 3
        assert [d["feature"] for d in wskt_pred["shap_top3_en"]] == [
            d["feature"] for d in wskt_pred["shap_top3_id"]
        ]

        r_bbca = client.post(
            "/v1/predict/distress",
            json={
                "ticker": "BBCA",
                "features": {
                    "is_banking_sector": True,
                    "annualized_eps": 430.0,
                    "per_ttm": 22.0,
                    "pbv": 4.5,
                    "roe_pct": 21.5,
                    "der": 4.8,
                    "leverage_assets_ratio": 0.82,
                    "equity_to_assets_ratio": 0.18,
                    "rev_growth_yoy_pct": 11.0,
                    "net_inc_growth_yoy_pct": 13.0,
                    "dividend_yield_pct": 3.0,
                    "dividend_streak_3y": 3,
                    "accruals_ratio": -0.04,
                    "altman_z_score": 7.2,
                    "beneish_m_score": -2.7,
                    "short_term_debt_pressure": 0.25,
                    "altman_z_sector_pct": 85.0,
                    "roe_sector_pct": 88.0,
                    "der_sector_pct": 40.0,
                    "accruals_sector_pct": 20.0,
                    "beneish_m_sector_pct": 18.0,
                },
            },
        )
        assert r_bbca.status_code == 200
        bbca_pred = r_bbca.json()
        assert bbca_pred["banking_sector_adjusted"] is True
        assert bbca_pred["risk_tier"] == "SAFE"
        assert wskt_pred["distress_prob"] > bbca_pred["distress_prob"]

        # Ticker-only lookup scoring against Neon repo
        r_lookup = client.post("/v1/predict/distress", json={"ticker": "wskt.jk"})
        assert r_lookup.status_code == 200
        assert r_lookup.json()["ticker"] == "WSKT"
        assert len(r_lookup.json()["shap_top3_en"]) == 3

        # Validation & 404 guards
        assert client.post("/v1/predict/distress", json={}).status_code == 422
        assert client.post("/v1/predict/distress", json={"ticker": "UNKNOWN"}).status_code == 404

    # Heuristic fallback mode when no model bundle exists yet
    fb_client, _ = _build_test_client(tmp_path, with_bundle=False)
    with fb_client:
        r_fb = fb_client.post(
            "/v1/predict/distress",
            json={
                "ticker": "WSKT",
                "features": {
                    "altman_z_score": 1.1,
                    "beneish_m_score": -1.0,
                    "accruals_ratio": 0.25,
                    "short_term_debt_pressure": 5.0,
                },
            },
        )
        assert r_fb.status_code == 200
        fb = r_fb.json()
        assert fb["model_source"] == "heuristic_fallback"
        assert fb["model_version"] == "rule-baseline-v0"
        assert fb["risk_tier"] in {"WATCH", "HIGH_RISK"}
        assert len(fb["shap_top3_en"]) == 3


def test_watchlist_jwt_auth_free_pro_caps_and_telegram_link(tmp_path: Path) -> None:
    """Verify JWT authentication, FREE 5-ticker cap, PRO unlimited, delete, and Telegram link."""
    client, repo = _build_test_client(tmp_path, with_bundle=True)
    free_tok = create_access_token(
        user_id=FREE_USER_ID,
        email="free.investor@arthala.id",
        secret=TEST_SIGNING_KEY,
    )
    pro_tok = create_access_token(
        user_id=PRO_USER_ID,
        email="pro.investor@arthala.id",
        secret=TEST_SIGNING_KEY,
    )
    expired_tok = create_access_token(
        user_id=FREE_USER_ID,
        email="free.investor@arthala.id",
        secret=TEST_SIGNING_KEY,
        expires_in_seconds=-10,
    )

    with client:
        # Unauthenticated, tampered, and expired JWT requests MUST return 401
        assert client.get("/v1/watchlist").status_code == 401
        assert client.post("/v1/watchlist", json={"ticker": "BBCA"}).status_code == 401
        assert (
            client.get(
                "/v1/watchlist", headers={"Authorization": f"Bearer {expired_tok}"}
            ).status_code
            == 401
        )
        assert (
            client.get(
                "/v1/watchlist", headers={"Authorization": "Bearer invalid.jwt.sig"}
            ).status_code
            == 401
        )

        free_hdr = {"Authorization": f"Bearer {free_tok}"}
        pro_hdr = {"Authorization": f"Bearer {pro_tok}"}

        # FREE user adds 5 tickers cleanly
        for sym in ("BBCA", "BBRI", "ASII", "TLKM", "UNVR"):
            resp = client.post("/v1/watchlist", json={"ticker": sym}, headers=free_hdr)
            assert resp.status_code == 201
            assert resp.json()["ticker"] == sym

        # Updating alert preferences on an existing watched ticker succeeds even at 5/5 cap
        r_upd = client.post(
            "/v1/watchlist",
            json={"ticker": "BBCA", "alert_on_anomaly": False},
            headers=free_hdr,
        )
        assert r_upd.status_code == 201
        assert r_upd.json()["alert_on_anomaly"] is False

        # Adding 6th distinct ticker as FREE user -> 403 Forbidden
        r_cap = client.post("/v1/watchlist", json={"ticker": "WSKT"}, headers=free_hdr)
        assert r_cap.status_code == 403
        assert "FREE plan watchlist limit" in r_cap.json()["detail"]

        # GET /v1/watchlist reflects FREE quota & 5 items
        r_list = client.get("/v1/watchlist", headers=free_hdr)
        assert r_list.status_code == 200
        wl = r_list.json()
        assert wl["plan_tier"] == "FREE"
        assert wl["is_pro_active"] is False
        assert wl["watchlist_limit"] == 5
        assert wl["telegram_connected"] is False
        assert len(wl["items"]) == 5

        # DELETE removes ticker; second delete -> 404
        r_del = client.delete("/v1/watchlist/bbca.jk", headers=free_hdr)
        assert r_del.status_code == 200
        assert r_del.json() == {"deleted": True, "ticker": "BBCA"}
        assert client.delete("/v1/watchlist/BBCA", headers=free_hdr).status_code == 404

        # Unknown ticker -> 404
        assert (
            client.post("/v1/watchlist", json={"ticker": "NOPE"}, headers=free_hdr).status_code
            == 404
        )

        # Telegram link token endpoint issues single-use deep link
        r_tg = client.post("/v1/watchlist/telegram-link", headers=free_hdr)
        assert r_tg.status_code == 200
        tg = r_tg.json()
        assert tg["bot_username"] == "ArthalaIDBot"
        assert tg["deep_link_url"] == f"https://t.me/ArthalaIDBot?start={tg['token']}"
        assert tg["expires_in_seconds"] == 900
        assert repo.users[FREE_USER_ID]["telegram_link_token"] == tg["token"]

        # PRO user has unlimited watchlist (all 6 tickers succeed)
        for sym in ("BBCA", "BBRI", "ASII", "TLKM", "UNVR", "WSKT"):
            assert (
                client.post("/v1/watchlist", json={"ticker": sym}, headers=pro_hdr).status_code
                == 201
            )
        pro_wl = client.get("/v1/watchlist", headers=pro_hdr).json()
        assert pro_wl["is_pro_active"] is True
        assert pro_wl["watchlist_limit"] is None
        assert pro_wl["telegram_connected"] is True
        assert len(pro_wl["items"]) == 6


def test_auth_register_login_me_and_telegram_link_flow(tmp_path: Path) -> None:
    """Verify /v1/auth/{register,login,me} issues real JWTs that persist Telegram link tokens."""
    client, repo = _build_test_client(tmp_path, with_bundle=True)
    # Generate ephemeral runtime inputs so no static password literals exist in test source.
    user_input = f"fixture-{uuid.uuid4().hex[:12]}"
    other_input = f"fixture-{uuid.uuid4().hex[:12]}"
    wrong_input = f"mismatch-{uuid.uuid4().hex[:12]}"

    with client:
        # Invalid payloads fail validation (422)
        assert (
            client.post(
                "/v1/auth/register",
                json={"email": "not-an-email", "password": user_input},
            ).status_code
            == 422
        )
        assert (
            client.post(
                "/v1/auth/register",
                json={"email": "short@arthala.id", "password": "short"},
            ).status_code
            == 422
        )

        # Register creates FREE account with salted scrypt hash & returns Bearer JWT
        r_reg = client.post(
            "/v1/auth/register",
            json={
                "email": "  Robit.Investor@Arthala.ID ",
                "password": user_input,
                "full_name": "Robit Al Hazmi",
                "preferred_lang": "id",
            },
        )
        assert r_reg.status_code == 201
        reg_body = r_reg.json()
        assert reg_body["token_type"] == "bearer"
        assert reg_body["expires_in_seconds"] >= 300
        user_id = reg_body["user"]["id"]
        assert reg_body["user"]["email"] == "robit.investor@arthala.id"
        assert reg_body["user"]["full_name"] == "Robit Al Hazmi"
        assert reg_body["user"]["preferred_lang"] == "id"
        assert reg_body["user"]["plan_tier"] == "FREE"
        assert reg_body["user"]["is_pro_active"] is False
        assert reg_body["user"]["telegram_connected"] is False

        stored_hash = repo.users[user_id]["password_hash"]
        assert stored_hash.startswith("scrypt$")
        assert user_input not in stored_hash

        # Duplicate email (case-insensitive) -> 409 Conflict
        r_dup = client.post(
            "/v1/auth/register",
            json={
                "email": "ROBIT.INVESTOR@arthala.id",
                "password": other_input,
            },
        )
        assert r_dup.status_code == 409

        # Wrong password & unknown email -> 401 Unauthorized
        assert (
            client.post(
                "/v1/auth/login",
                json={"email": "robit.investor@arthala.id", "password": wrong_input},
            ).status_code
            == 401
        )
        assert (
            client.post(
                "/v1/auth/login",
                json={"email": "nobody@arthala.id", "password": user_input},
            ).status_code
            == 401
        )

        # Valid login returns fresh Bearer JWT
        r_login = client.post(
            "/v1/auth/login",
            json={"email": "ROBIT.INVESTOR@arthala.id", "password": user_input},
        )
        assert r_login.status_code == 200
        token = r_login.json()["access_token"]
        auth_hdr = {"Authorization": f"Bearer {token}"}

        # GET /v1/auth/me resolves live profile & rejects missing auth
        assert client.get("/v1/auth/me").status_code == 401
        r_me = client.get("/v1/auth/me", headers=auth_hdr)
        assert r_me.status_code == 200
        assert r_me.json()["id"] == user_id
        assert r_me.json()["telegram_connected"] is False

        # Issuing Telegram link token persists real token on the Neon user row
        r_tg = client.post("/v1/watchlist/telegram-link", headers=auth_hdr)
        assert r_tg.status_code == 200
        tg = r_tg.json()
        assert tg["deep_link_url"] == f"https://t.me/ArthalaIDBot?start={tg['token']}"
        assert repo.users[user_id]["telegram_link_token"] == tg["token"]


def test_auth_password_hashing_and_per_ip_rate_limiting(tmp_path: Path) -> None:
    """Verify scrypt verification edge cases and 429 per-IP rate limiting on auth routes."""
    sample_input = f"fixture-{uuid.uuid4().hex[:12]}"
    mismatch_input = f"mismatch-{uuid.uuid4().hex[:12]}"
    h1 = hash_password(sample_input)
    h2 = hash_password(sample_input)
    assert h1 != h2  # Unique random salt per call
    assert verify_password(sample_input, h1) is True
    assert verify_password(mismatch_input, h1) is False
    assert verify_password(sample_input, None) is False
    assert verify_password(sample_input, "not-a-valid-hash") is False

    repo = _FakeApiRepository()
    settings = ApiSettings(
        APP_ENV="ci",
        API_JWT_SECRET=TEST_SIGNING_KEY,
        API_LOAD_MODEL_FROM_S3=False,
        AUTH_RATE_LIMIT_MAX_REQUESTS=2,
        AUTH_RATE_LIMIT_WINDOW_SECONDS=60,
    )
    app = create_app(settings=settings, repo=repo, load_model_on_startup=False)
    with TestClient(app) as client:
        ip_a = {"X-Forwarded-For": "203.0.113.10"}
        ip_b = {"X-Forwarded-For": "203.0.113.20"}

        # First 2 attempts from IP A allowed (401 because user does not exist)
        assert (
            client.post(
                "/v1/auth/login",
                json={"email": "x@arthala.id", "password": mismatch_input},
                headers=ip_a,
            ).status_code
            == 401
        )
        assert (
            client.post(
                "/v1/auth/login",
                json={"email": "x@arthala.id", "password": mismatch_input},
                headers=ip_a,
            ).status_code
            == 401
        )
        # 3rd attempt from IP A -> 429 Too Many Requests with Retry-After
        r_limited = client.post(
            "/v1/auth/login",
            json={"email": "x@arthala.id", "password": mismatch_input},
            headers=ip_a,
        )
        assert r_limited.status_code == 429
        assert int(r_limited.headers["retry-after"]) >= 1

        # Distinct client IP B is still allowed
        assert (
            client.post(
                "/v1/auth/login",
                json={"email": "x@arthala.id", "password": mismatch_input},
                headers=ip_b,
            ).status_code
            == 401
        )


def test_online_ticker_inference_populates_all_21_features_including_sector_percentiles(
    tmp_path: Path,
) -> None:
    """Verify ticker-only POST /v1/predict/distress has full 21/21 online/offline parity."""
    bundle_path = _create_trained_bundle_file(tmp_path / "model_bundle.joblib")
    repo = _FakeApiRepository()
    settings = ApiSettings(
        APP_ENV="ci",
        API_JWT_SECRET=TEST_SIGNING_KEY,
        API_MODEL_BUNDLE_PATH=str(bundle_path),
        API_LOAD_MODEL_FROM_S3=False,
    )
    captured_features: list[dict[str, Any]] = []

    class _CapturingInferenceService(DistressInferenceService):
        async def predict(
            self,
            features: Mapping[str, Any],
            *,
            ticker: str | None = None,
            top_k: int = 3,
        ) -> OnlinePredictionResult:
            captured_features.append(dict(features))
            return await super().predict(features, ticker=ticker, top_k=top_k)

    inference = _CapturingInferenceService(settings)

    app = create_app(settings=settings, repo=repo, inference=inference)
    with TestClient(app) as client:
        resp = client.post("/v1/predict/distress", json={"ticker": "BBCA", "top_k": 3})
        assert resp.status_code == 200
        body = resp.json()
        assert body["ticker"] == "BBCA"
        assert body["banking_sector_adjusted"] is True
        assert body["risk_tier"] == "SAFE"

        assert len(captured_features) == 1
        sent = captured_features[0]
        # Every single one of the 21 LightGBM features must be populated (no NaN sector pcts)
        for col in MODEL_FEATURE_COLUMNS:
            assert sent.get(col) is not None, f"Missing online feature: {col}"
        assert sent["altman_z_sector_pct"] == 100.0
        assert sent["roe_sector_pct"] == 100.0
        assert sent["der_sector_pct"] == 100.0
        assert sent["accruals_sector_pct"] == 100.0
        assert sent["beneish_m_sector_pct"] == 50.0
        assert sent["dividend_streak_3y"] == 0
        # Verify cash_and_equivalents_idr is included in short_term_debt_pressure denominator
        # matching dbt Gold feat_distress_anomaly.sql: 11T / (95T + 47.5T) = 0.0772
        assert sent["short_term_debt_pressure"] == round(11.0 / (95.0 + 47.5), 4)

        # Verify cash-rich non-bank corporate (ASII): 64T / (47.5T + 26T) = 0.8707 (NOT 1.85!)
        asii_resp = client.post("/v1/predict/distress", json={"ticker": "ASII", "top_k": 3})
        assert asii_resp.status_code == 200
        assert captured_features[-1]["short_term_debt_pressure"] == round(64.0 / (47.5 + 26.0), 4)

        # No SHAP driver should show N/A when all 21 features are present
        for driver in body["shap_top3_en"] + body["shap_top3_id"]:
            assert driver["formatted_value"] != "N/A"
            assert driver["feature_value"] is not None

    # Verify PostgresApiRepository.get_online_inference_context SQL execution & float/int parsing
    class _FakeCursor:
        def __init__(self, rows: list[dict[str, Any] | None]) -> None:
            self._rows = list(rows)
            self.executed: list[tuple[str, tuple[Any, ...]]] = []

        async def __aenter__(self) -> _FakeCursor:
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

        async def execute(self, query: str, params: tuple[Any, ...] = ()) -> None:
            self.executed.append((query, params))

        async def fetchone(self) -> dict[str, Any] | None:
            return self._rows.pop(0) if self._rows else None

    class _FakeConn:
        def __init__(self, cur: _FakeCursor) -> None:
            self._cur = cur

        async def __aenter__(self) -> _FakeConn:
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

        def cursor(self) -> _FakeCursor:
            return self._cur

    class _FakePool:
        def __init__(self, conn: _FakeConn) -> None:
            self._conn = conn

        def connection(self) -> _FakeConn:
            return self._conn

    async def _run_pg_ctx() -> None:
        pg_repo = PostgresApiRepository(settings)
        cur = _FakeCursor(
            [
                {
                    "altman_z_sector_pct": 100.0,
                    "roe_sector_pct": 100.0,
                    "der_sector_pct": 25.0,
                    "accruals_sector_pct": 50.0,
                    "beneish_m_sector_pct": 50.0,
                },
                {"dividend_streak_3y": 2},
            ]
        )
        pg_repo._pool = _FakePool(_FakeConn(cur))  # type: ignore[assignment]
        ctx = await pg_repo.get_online_inference_context("BBCA", as_of_date=date(2026, 11, 14))
        assert ctx == {
            "dividend_streak_3y": 2,
            "altman_z_sector_pct": 100.0,
            "roe_sector_pct": 100.0,
            "der_sector_pct": 25.0,
            "accruals_sector_pct": 50.0,
            "beneish_m_sector_pct": 50.0,
        }
        assert len(cur.executed) == 2
        assert "FILTER (WHERE sp.altman_z_score" in cur.executed[0][0]
        assert "fct_dividend_calendar" in cur.executed[1][0]

    asyncio.run(_run_pg_ctx())


def test_api_package_decoupled_from_heavy_batch_pipelines() -> None:
    """Ensure ``apps/api/app`` imports zero heavy batch deps (mlflow/evidently/duckdb)."""
    api_root = Path(__file__).resolve().parents[1] / "app"
    forbidden = ("pipelines.", "mlflow", "evidently", "duckdb", "playwright", "dbt")
    for py_file in api_root.rglob("*.py"):
        for line in py_file.read_text(encoding="utf-8").splitlines():
            stripped = line.strip()
            if stripped.startswith(("import ", "from ")):
                for banned in forbidden:
                    assert banned not in stripped, (
                        f"VPS RAM guardrail violation: {py_file.name} imports '{banned}'"
                    )


def test_dividends_calendar_and_ticker_detail_expose_v15_dividend_safety(tmp_path: Path) -> None:
    """Verify ``dividend_safety_tier`` and ``dividend_cut_prob`` serialize on API responses."""
    client, repo = _build_test_client(tmp_path, with_bundle=False)
    for row in repo.dividends:
        if row["ticker"] == "BBCA":
            row["dividend_safety_tier"] = "SAFE"
            row["dividend_cut_prob"] = 0.08125
        elif row["ticker"] == "UNVR":
            row["dividend_safety_tier"] = "AT_RISK"
            row["dividend_cut_prob"] = 0.7145

    with client:
        r_cal = client.get("/v1/dividends/calendar?page_size=20")
        assert r_cal.status_code == 200
        cal_items = {item["ticker"]: item for item in r_cal.json()["items"]}
        assert cal_items["BBCA"]["dividend_safety_tier"] == "SAFE"
        assert abs(cal_items["BBCA"]["dividend_cut_prob"] - 0.08125) < 1e-6

        r_bbca = client.get("/v1/tickers/BBCA")
        assert r_bbca.status_code == 200
        divs = r_bbca.json()["dividends"]
        assert len(divs) >= 1
        assert divs[0]["dividend_safety_tier"] == "SAFE"
        assert abs(divs[0]["dividend_cut_prob"] - 0.08125) < 1e-6
