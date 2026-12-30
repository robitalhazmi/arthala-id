"""Ticker deep-dive endpoint (``GET /v1/tickers/{symbol}``)."""

from __future__ import annotations

import asyncio
import json
from datetime import date
from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request, status

from apps.api.app.core.db import ApiRepositoryProtocol, normalize_ticker_symbol
from apps.api.app.ml.shap_mapper import ShapDriverExplanation
from apps.api.app.schemas.api import (
    DividendItem,
    DividendSafetyTier,
    OhlcvPoint,
    QuarterlyFinancialItem,
    RiskTier,
    TickerDetailResponse,
    TickerLatestMetrics,
    TickerProfile,
)

router = APIRouter(prefix="/v1", tags=["tickers"])


def _opt_float(val: Any) -> float | None:
    return float(val) if val is not None else None


def _opt_int(val: Any) -> int | None:
    return int(val) if val is not None else None


def _opt_risk_tier(val: Any) -> RiskTier | None:
    raw = str(val).strip().upper() if val is not None else ""
    if raw == "SAFE":
        return "SAFE"
    if raw == "WATCH":
        return "WATCH"
    if raw == "HIGH_RISK":
        return "HIGH_RISK"
    return None


def _opt_dividend_safety_tier(val: Any) -> DividendSafetyTier | None:
    raw = str(val).strip().upper() if val is not None else ""
    if raw == "SAFE":
        return "SAFE"
    if raw == "WATCH":
        return "WATCH"
    if raw == "AT_RISK":
        return "AT_RISK"
    return None


def _parse_shap_list(raw: Any) -> list[ShapDriverExplanation]:
    parsed: Any = raw
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return []
    if not isinstance(parsed, list):
        return []
    drivers: list[ShapDriverExplanation] = []
    for entry in parsed:
        if isinstance(entry, ShapDriverExplanation):
            drivers.append(entry)
        elif isinstance(entry, dict):
            drivers.append(ShapDriverExplanation.model_validate(entry))
    return drivers


@router.get("/tickers/{symbol}", response_model=TickerDetailResponse)
async def get_ticker_detail(
    symbol: str,
    request: Request,
    price_days: int = Query(default=180, ge=5, le=1095),
    quarters: int = Query(default=12, ge=1, le=20),
) -> TickerDetailResponse:
    """Return profile, OHLCV price series, quarterly fundamentals, dividends, and EN/ID SHAP."""
    ticker = normalize_ticker_symbol(symbol)
    if not ticker:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid ticker symbol",
        )

    repo: ApiRepositoryProtocol = request.app.state.repo
    row = await repo.get_ticker_profile_and_latest(ticker)
    if row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Ticker '{ticker}' not found",
        )

    fin_rows, div_rows, price_rows = await asyncio.gather(
        repo.get_quarterly_financials(ticker, limit=quarters),
        repo.get_ticker_dividends(ticker, limit=12),
        repo.get_price_series(ticker, days=price_days),
    )

    sub_sector = str(row["sub_sector"]) if row.get("sub_sector") is not None else None
    is_bank = bool(sub_sector and "bank" in sub_sector.lower())
    profile = TickerProfile(
        ticker=str(row["ticker"]),
        company_name=str(row["company_name"]),
        sector=str(row["sector"]) if row.get("sector") is not None else None,
        sub_sector=sub_sector,
        listing_board=str(row["listing_board"]) if row.get("listing_board") is not None else None,
        special_notations=[str(n) for n in (row.get("special_notations") or [])],
        is_active=bool(row.get("is_active", True)),
        is_banking_sector=is_bank,
    )

    latest: TickerLatestMetrics | None = None
    if row.get("as_of_date") is not None:
        latest = TickerLatestMetrics(
            as_of_date=row["as_of_date"],
            close_price=_opt_float(row.get("close_price")),
            daily_change_pct=_opt_float(row.get("daily_change_pct")),
            volume=_opt_int(row.get("volume")),
            market_cap_idr=_opt_float(row.get("market_cap_idr")),
            ttm_eps=_opt_float(row.get("ttm_eps")),
            per_ttm=_opt_float(row.get("per_ttm")),
            pbv=_opt_float(row.get("pbv")),
            roe_pct=_opt_float(row.get("roe_pct")),
            der=_opt_float(row.get("der")),
            rev_growth_yoy_pct=_opt_float(row.get("rev_growth_yoy_pct")),
            net_inc_growth_yoy_pct=_opt_float(row.get("net_inc_growth_yoy_pct")),
            dividend_yield_pct=_opt_float(row.get("dividend_yield_pct")),
            altman_z_score=_opt_float(row.get("altman_z_score")),
            beneish_m_score=_opt_float(row.get("beneish_m_score")),
            distress_prob=_opt_float(row.get("distress_prob")),
            risk_tier=_opt_risk_tier(row.get("risk_tier")),
            model_version=(
                str(row["model_version"]) if row.get("model_version") is not None else None
            ),
            updated_at=row.get("updated_at"),
        )

    price_series = [
        OhlcvPoint(
            trade_date=p["trade_date"],
            open=float(p["open"]),
            high=float(p["high"]),
            low=float(p["low"]),
            close=float(p["close"]),
            volume=int(p.get("volume") or 0),
            daily_change_pct=float(p.get("daily_change_pct") or 0.0),
        )
        for p in price_rows
    ]
    if (
        not price_series
        and latest is not None
        and isinstance(latest.as_of_date, date)
        and latest.close_price is not None
    ):
        price_series = [
            OhlcvPoint(
                trade_date=latest.as_of_date,
                open=latest.close_price,
                high=latest.close_price,
                low=latest.close_price,
                close=latest.close_price,
                volume=latest.volume or 0,
                daily_change_pct=latest.daily_change_pct or 0.0,
            )
        ]

    quarterly_financials = [
        QuarterlyFinancialItem(
            fiscal_year=int(f["fiscal_year"]),
            fiscal_quarter=int(f["fiscal_quarter"]),
            revenue_idr=_opt_float(f.get("revenue_idr")),
            net_income_idr=_opt_float(f.get("net_income_idr")),
            operating_cf_idr=_opt_float(f.get("operating_cf_idr")),
            total_assets_idr=_opt_float(f.get("total_assets_idr")),
            total_liabilities_idr=_opt_float(f.get("total_liabilities_idr")),
            total_equity_idr=_opt_float(f.get("total_equity_idr")),
            short_term_debt_idr=_opt_float(f.get("short_term_debt_idr")),
            eps=_opt_float(f.get("eps")),
            filing_date=f.get("filing_date"),
        )
        for f in fin_rows
    ]

    dividends = [
        DividendItem(
            id=int(d["id"]),
            fiscal_year=_opt_int(d.get("fiscal_year")),
            dividend_per_share=float(d["dividend_per_share"]),
            currency=str(d.get("currency") or "IDR"),
            cum_date=d["cum_date"],
            ex_date=d.get("ex_date"),
            recording_date=d.get("recording_date"),
            payment_date=d.get("payment_date"),
            payout_ratio_pct=_opt_float(d.get("payout_ratio_pct")),
            dividend_safety_tier=_opt_dividend_safety_tier(d.get("dividend_safety_tier")),
            dividend_cut_prob=_opt_float(d.get("dividend_cut_prob")),
        )
        for d in div_rows
    ]

    return TickerDetailResponse(
        profile=profile,
        latest=latest,
        shap_top3_en=_parse_shap_list(row.get("shap_top3_en")),
        shap_top3_id=_parse_shap_list(row.get("shap_top3_id")),
        price_series=price_series,
        quarterly_financials=quarterly_financials,
        dividends=dividends,
    )
