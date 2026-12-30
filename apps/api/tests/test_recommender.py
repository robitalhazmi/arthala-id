"""Offline unit & FastAPI integration tests for v2 Portfolio Risk Recommender (Task 6.3)."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any

from fastapi.testclient import TestClient

from apps.api.app.core.config import ApiSettings
from apps.api.app.core.security import create_access_token
from apps.api.app.main import create_app
from apps.api.app.ml.model_loader import DistressInferenceService
from apps.api.app.ml.recommender import recommend_for_watchlist
from apps.api.tests.test_api_endpoints import (
    PRO_USER_ID,
    TEST_SIGNING_KEY,
    _FakeApiRepository,
)


def _sample_universe() -> list[dict[str, Any]]:
    return [
        {
            "ticker": "BBCA",
            "company_name": "PT Bank Central Asia Tbk",
            "sector": "Financials",
            "sub_sector": "Banks",
            "listing_board": "Main",
            "special_notations": [],
            "as_of_date": date(2026, 12, 30),
            "close_price": 6050.0,
            "daily_change_pct": 0.4,
            "per_ttm": 12.2,
            "pbv": 2.6,
            "roe_pct": 21.3,
            "dividend_yield_pct": 6.0,
            "altman_z_score": 6.38,
            "distress_prob": 0.005,
            "risk_tier": "SAFE",
        },
        {
            "ticker": "BBRI",
            "company_name": "PT Bank Rakyat Indonesia (Persero) Tbk",
            "sector": "Financials",
            "sub_sector": "Banks",
            "listing_board": "Main",
            "special_notations": [],
            "as_of_date": date(2026, 12, 30),
            "close_price": 3070.0,
            "daily_change_pct": -0.2,
            "per_ttm": 8.4,
            "pbv": 1.6,
            "roe_pct": 18.8,
            "dividend_yield_pct": 6.8,
            "altman_z_score": 5.20,
            "distress_prob": 0.011,
            "risk_tier": "SAFE",
        },
        {
            "ticker": "BMRI",
            "company_name": "PT Bank Mandiri (Persero) Tbk",
            "sector": "Financials",
            "sub_sector": "Banks",
            "listing_board": "Main",
            "special_notations": [],
            "as_of_date": date(2026, 12, 30),
            "close_price": 4040.0,
            "daily_change_pct": 0.5,
            "per_ttm": 7.5,
            "pbv": 1.4,
            "roe_pct": 19.6,
            "dividend_yield_pct": 9.5,
            "altman_z_score": 5.45,
            "distress_prob": 0.009,
            "risk_tier": "SAFE",
        },
        {
            "ticker": "BBNI",
            "company_name": "PT Bank Negara Indonesia (Persero) Tbk",
            "sector": "Financials",
            "sub_sector": "Banks",
            "listing_board": "Main",
            "special_notations": [],
            "as_of_date": date(2026, 12, 30),
            "close_price": 3330.0,
            "daily_change_pct": 0.3,
            "per_ttm": 6.2,
            "pbv": 0.9,
            "roe_pct": 14.5,
            "dividend_yield_pct": 10.5,
            "altman_z_score": 4.90,
            "distress_prob": 0.012,
            "risk_tier": "SAFE",
        },
        {
            "ticker": "ASII",
            "company_name": "PT Astra International Tbk",
            "sector": "Industrials",
            "sub_sector": "Conglomerates",
            "listing_board": "Main",
            "special_notations": [],
            "as_of_date": date(2026, 12, 30),
            "close_price": 5550.0,
            "daily_change_pct": 0.8,
            "per_ttm": 7.8,
            "pbv": 1.05,
            "roe_pct": 15.2,
            "dividend_yield_pct": 7.0,
            "altman_z_score": 5.80,
            "distress_prob": 0.008,
            "risk_tier": "SAFE",
        },
        {
            "ticker": "TLKM",
            "company_name": "PT Telkom Indonesia (Persero) Tbk",
            "sector": "Infrastructures",
            "sub_sector": "Telecom",
            "listing_board": "Main",
            "special_notations": [],
            "as_of_date": date(2026, 12, 30),
            "close_price": 2180.0,
            "daily_change_pct": -0.5,
            "per_ttm": 10.4,
            "pbv": 1.65,
            "roe_pct": 16.4,
            "dividend_yield_pct": 10.2,
            "altman_z_score": 4.65,
            "distress_prob": 0.015,
            "risk_tier": "SAFE",
        },
        {
            "ticker": "UNVR",
            "company_name": "PT Unilever Indonesia Tbk",
            "sector": "Consumer Non-Cyclicals",
            "sub_sector": "FMCG",
            "listing_board": "Main",
            "special_notations": [],
            "as_of_date": date(2026, 12, 30),
            "close_price": 1415.0,
            "daily_change_pct": 0.0,
            "per_ttm": 15.2,
            "pbv": 14.5,
            "roe_pct": 85.0,
            "dividend_yield_pct": 12.3,
            "altman_z_score": 4.10,
            "distress_prob": 0.025,
            "risk_tier": "SAFE",
        },
        {
            "ticker": "WSKT",
            "company_name": "PT Waskita Karya (Persero) Tbk",
            "sector": "Infrastructures",
            "sub_sector": "Construction",
            "listing_board": "Watchlist",
            "special_notations": ["E", "L", "X"],
            "as_of_date": date(2026, 12, 30),
            "close_price": 202.0,
            "daily_change_pct": -4.7,
            "per_ttm": -1.5,
            "pbv": -0.85,
            "roe_pct": -42.5,
            "dividend_yield_pct": 0.0,
            "altman_z_score": 1.12,
            "distress_prob": 0.892,
            "risk_tier": "HIGH_RISK",
        },
    ]


def _sample_dividends() -> list[dict[str, Any]]:
    return [
        {"ticker": "BBCA", "dividend_safety_tier": "SAFE", "dividend_cut_prob": 0.007},
        {"ticker": "BBRI", "dividend_safety_tier": "SAFE", "dividend_cut_prob": 0.011},
        {"ticker": "BMRI", "dividend_safety_tier": "SAFE", "dividend_cut_prob": 0.009},
        {"ticker": "BBNI", "dividend_safety_tier": "SAFE", "dividend_cut_prob": 0.008},
        {"ticker": "ASII", "dividend_safety_tier": "SAFE", "dividend_cut_prob": 0.007},
        {"ticker": "TLKM", "dividend_safety_tier": "SAFE", "dividend_cut_prob": 0.019},
        {"ticker": "UNVR", "dividend_safety_tier": "WATCH", "dividend_cut_prob": 0.340},
    ]


def test_bank_heavy_watchlist_flags_high_concentration_and_ranks_non_financial_diversifiers() -> (
    None
):
    """100% Financials watchlist (HHI=1.0) must prioritize non-bank SAFE diversifiers & drop FCA."""
    res = recommend_for_watchlist(
        watched_tickers=["BBCA", "BBRI", "BMRI"],
        universe_rows=_sample_universe(),
        dividend_rows=_sample_dividends(),
        risk_profile="BALANCED",
        limit=5,
        source="watchlist",
    )

    profile = res.portfolio_profile
    assert profile.watched_count == 3
    assert profile.sector_count == 1
    assert profile.hhi_index == 1.0
    assert profile.concentration_tier == "HIGH"
    assert profile.dominant_sector == "Financials"
    assert profile.dominant_sector_weight_pct == 100.0
    assert profile.diversification_score < 35.0
    assert "Financials" in profile.summary_en
    assert "Financials" in profile.summary_id

    rec_tickers = [c.ticker for c in res.recommendations]
    # Already watched & HIGH_RISK / FCA WSKT must never be recommended
    assert not ({"BBCA", "BBRI", "BMRI", "WSKT"} & set(rec_tickers))
    assert len(rec_tickers) == 4  # ASII, TLKM, UNVR, BBNI

    # Non-financial diversifiers (ASII, TLKM, UNVR) must ALL outrank 4th bank BBNI!
    assert set(rec_tickers[:3]) == {"ASII", "TLKM", "UNVR"}
    assert rec_tickers[-1] == "BBNI"

    top = res.recommendations[0]
    assert top.diversifies_sector is True
    assert top.projected_hhi == 0.625  # 3/4 Financials + 1/4 new sector -> 0.5625 + 0.0625
    assert top.projected_hhi_delta == 0.375
    assert top.match_score > res.recommendations[-1].match_score
    assert len(top.reasons_en) >= 2 and len(top.reasons_id) >= 2

    bbni_rec = next(c for c in res.recommendations if c.ticker == "BBNI")
    assert bbni_rec.diversifies_sector is False
    assert bbni_rec.projected_hhi_delta == 0.0


def test_well_diversified_and_cold_start_profiles_behave_cleanly() -> None:
    """Verify cold-start empty watchlist and well-diversified 4-sector basket diagnostics."""
    cold = recommend_for_watchlist(
        watched_tickers=[],
        universe_rows=_sample_universe(),
        dividend_rows=_sample_dividends(),
        risk_profile="INCOME",
        limit=4,
        source="cold_start",
    )
    assert cold.portfolio_profile.concentration_tier == "EMPTY"
    assert cold.portfolio_profile.watched_count == 0
    assert cold.portfolio_profile.diversification_score == 0.0
    assert len(cold.recommendations) == 4
    assert all(c.ticker != "WSKT" for c in cold.recommendations)

    balanced_basket = recommend_for_watchlist(
        watched_tickers=["BBCA", "ASII", "TLKM", "UNVR"],
        universe_rows=_sample_universe(),
        dividend_rows=_sample_dividends(),
        risk_profile="CONSERVATIVE",
        limit=3,
        source="custom_tickers",
    )
    assert balanced_basket.portfolio_profile.concentration_tier == "WELL_DIVERSIFIED"
    assert balanced_basket.portfolio_profile.hhi_index == 0.25
    assert balanced_basket.portfolio_profile.diversification_score >= 95.0


def test_fastapi_watchlist_and_screener_recommendation_endpoints() -> None:
    """Verify authenticated /v1/watchlist/recommendations & public /v1/screener/recommendations."""
    repo = _FakeApiRepository()
    # Add extra non-financial ticker into fake repo so diversification ranking exercises >1 sector
    repo.tickers["ASII"] = {
        "ticker": "ASII",
        "company_name": "PT Astra International Tbk",
        "sector": "Industrials",
        "sub_sector": "Conglomerates",
        "listing_board": "Main",
        "special_notations": [],
        "is_active": True,
        "as_of_date": date(2026, 11, 28),
        "close_price": 5550.0,
        "daily_change_pct": 0.9,
        "volume": 35_000_000,
        "market_cap_idr": 225_000_000_000_000.0,
        "ttm_eps": 710.0,
        "per_ttm": 7.8,
        "pbv": 1.05,
        "roe_pct": 15.2,
        "der": 0.65,
        "rev_growth_yoy_pct": 5.5,
        "net_inc_growth_yoy_pct": 4.2,
        "dividend_yield_pct": 7.0,
        "altman_z_score": 5.8,
        "beneish_m_score": -2.5,
        "distress_prob": 0.008,
        "risk_tier": "SAFE",
        "shap_top3_en": [],
        "shap_top3_id": [],
        "model_version": "arthala-distress-lgbm-v4",
        "updated_at": datetime.now(tz=UTC),
    }
    repo.dividends.append(
        {
            "id": 901,
            "ticker": "ASII",
            "company_name": "PT Astra International Tbk",
            "sector": "Industrials",
            "fiscal_year": 2025,
            "dividend_per_share": 292.0,
            "currency": "IDR",
            "cum_date": date(2026, 5, 4),
            "ex_date": date(2026, 5, 5),
            "recording_date": date(2026, 5, 6),
            "payment_date": date(2026, 5, 25),
            "payout_ratio_pct": 41.0,
            "dividend_safety_tier": "SAFE",
            "dividend_cut_prob": 0.007,
            "close_price": 5550.0,
            "dividend_yield_pct": 7.0,
            "risk_tier": "SAFE",
        }
    )
    repo.watchlists[(PRO_USER_ID, "BBCA")] = {
        "user_id": PRO_USER_ID,
        "ticker": "BBCA",
        "alert_on_disclosure": True,
        "alert_on_anomaly": True,
        "alert_on_dividend": True,
        "alert_on_risk_shift": True,
        "created_at": datetime.now(tz=UTC) - timedelta(days=1),
    }

    settings = ApiSettings(
        APP_ENV="ci",
        API_JWT_SECRET=TEST_SIGNING_KEY,
        API_LOAD_MODEL_FROM_S3=False,
    )
    app = create_app(
        settings=settings,
        repo=repo,
        inference=DistressInferenceService(settings),
        load_model_on_startup=False,
    )
    pro_token = create_access_token(
        user_id=PRO_USER_ID,
        email="pro@arthala.id",
        secret=TEST_SIGNING_KEY,
    )

    with TestClient(app) as client:
        # 1. Unauthenticated /v1/watchlist/recommendations -> 401
        unauth = client.get("/v1/watchlist/recommendations")
        assert unauth.status_code == 401

        # 2. Authenticated /v1/watchlist/recommendations analyzes BBCA and recommends ASII
        auth_resp = client.get(
            "/v1/watchlist/recommendations?risk_profile=INCOME&limit=5",
            headers={"Authorization": f"Bearer {pro_token}"},
        )
        assert auth_resp.status_code == 200
        body = auth_resp.json()
        assert body["source"] == "watchlist"
        assert body["risk_profile"] == "INCOME"
        assert body["analyzed_tickers"] == ["BBCA"]
        assert body["portfolio_profile"]["dominant_sector"] == "Financials"
        assert body["portfolio_profile"]["hhi_index"] == 1.0
        rec_tickers = [item["ticker"] for item in body["recommendations"]]
        assert "ASII" in rec_tickers
        assert "BBCA" not in rec_tickers
        assert "WSKT" not in rec_tickers

        # 3. Public read-only /v1/screener/recommendations -> works with custom tickers & cold start
        pub_resp = client.get("/v1/screener/recommendations?tickers=bbca.jk&risk_profile=BALANCED")
        assert pub_resp.status_code == 200
        pub_body = pub_resp.json()
        assert pub_body["source"] == "custom_tickers"
        assert pub_body["analyzed_tickers"] == ["BBCA"]
        assert pub_body["recommendations"][0]["ticker"] == "ASII"
        assert pub_body["recommendations"][0]["diversifies_sector"] is True

        cold_resp = client.get("/v1/screener/recommendations?risk_profile=CONSERVATIVE&limit=3")
        assert cold_resp.status_code == 200
        assert cold_resp.json()["source"] == "cold_start"
