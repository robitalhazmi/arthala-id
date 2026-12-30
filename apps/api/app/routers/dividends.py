"""IDX dividend & cum-date calendar endpoint (``GET /v1/dividends/calendar``)."""

from __future__ import annotations

import math
from datetime import date
from typing import Annotated, Any

from fastapi import APIRouter, Query, Request

from apps.api.app.core.db import ApiRepositoryProtocol
from apps.api.app.schemas.api import (
    DividendCalendarItem,
    DividendCalendarResponse,
    DividendSafetyTier,
    RiskTier,
)

router = APIRouter(prefix="/v1/dividends", tags=["dividends"])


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


@router.get("/calendar", response_model=DividendCalendarResponse)
async def get_dividend_calendar(
    request: Request,
    from_date: Annotated[date | None, Query()] = None,
    to_date: Annotated[date | None, Query()] = None,
    ticker: Annotated[str | None, Query(max_length=12)] = None,
    upcoming_only: Annotated[bool, Query()] = False,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=200)] = 50,
) -> DividendCalendarResponse:
    """Return paginated IDX dividend cum-date / payment-date calendar backed by Neon index."""
    repo: ApiRepositoryProtocol = request.app.state.repo
    rows, total = await repo.query_dividend_calendar(
        from_date=from_date,
        to_date=to_date,
        ticker=ticker,
        upcoming_only=upcoming_only,
        page=page,
        page_size=page_size,
    )

    items = [
        DividendCalendarItem(
            id=int(r["id"]),
            ticker=str(r["ticker"]),
            company_name=str(r["company_name"]),
            sector=str(r["sector"]) if r.get("sector") is not None else None,
            fiscal_year=_opt_int(r.get("fiscal_year")),
            dividend_per_share=float(r["dividend_per_share"]),
            currency=str(r.get("currency") or "IDR"),
            cum_date=r["cum_date"],
            ex_date=r.get("ex_date"),
            recording_date=r.get("recording_date"),
            payment_date=r.get("payment_date"),
            payout_ratio_pct=_opt_float(r.get("payout_ratio_pct")),
            dividend_safety_tier=_opt_dividend_safety_tier(r.get("dividend_safety_tier")),
            dividend_cut_prob=_opt_float(r.get("dividend_cut_prob")),
            close_price=_opt_float(r.get("close_price")),
            dividend_yield_pct=_opt_float(r.get("dividend_yield_pct")),
            risk_tier=_opt_risk_tier(r.get("risk_tier")),
        )
        for r in rows
    ]
    total_pages = max(1, math.ceil(total / page_size)) if total > 0 else 0
    return DividendCalendarResponse(
        items=items,
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages,
    )
