"""Public IDX stock screener endpoint (``GET /v1/screener``)."""

from __future__ import annotations

import math
from datetime import date
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Query, Request

from apps.api.app.core.db import ApiRepositoryProtocol
from apps.api.app.ml.recommender import build_portfolio_recommendations_from_repo
from apps.api.app.schemas.api import (
    PortfolioRecommendationsResponse,
    RiskProfile,
    RiskTier,
    ScreenerItem,
    ScreenerResponse,
)

router = APIRouter(prefix="/v1", tags=["screener"])

ScreenerSortKey = Literal[
    "ticker",
    "close_price",
    "daily_change_pct",
    "volume",
    "market_cap_idr",
    "per_ttm",
    "pbv",
    "roe_pct",
    "der",
    "rev_growth_yoy_pct",
    "net_inc_growth_yoy_pct",
    "dividend_yield_pct",
    "altman_z_score",
    "beneish_m_score",
    "distress_prob",
]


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


@router.get("/screener", response_model=ScreenerResponse)
async def list_screener(
    request: Request,
    q: Annotated[str | None, Query(max_length=64, description="Search ticker or company")] = None,
    sector: Annotated[str | None, Query(max_length=100)] = None,
    risk_tier: Annotated[RiskTier | None, Query()] = None,
    min_per: Annotated[float | None, Query()] = None,
    max_per: Annotated[float | None, Query()] = None,
    min_pbv: Annotated[float | None, Query()] = None,
    max_pbv: Annotated[float | None, Query()] = None,
    min_roe: Annotated[float | None, Query()] = None,
    max_der: Annotated[float | None, Query()] = None,
    min_dividend_yield: Annotated[float | None, Query(ge=0.0, le=100.0)] = None,
    only_fca: Annotated[bool | None, Query()] = None,
    sort_by: Annotated[ScreenerSortKey, Query()] = "market_cap_idr",
    sort_dir: Annotated[Literal["asc", "desc"], Query()] = "desc",
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 25,
) -> ScreenerResponse:
    """Filter, sort, and paginate IDX issuers backed by Neon covering indexes."""
    repo: ApiRepositoryProtocol = request.app.state.repo
    rows, total, sectors = await repo.query_screener(
        q=q,
        sector=sector,
        risk_tier=risk_tier,
        min_per=min_per,
        max_per=max_per,
        min_pbv=min_pbv,
        max_pbv=max_pbv,
        min_roe=min_roe,
        max_der=max_der,
        min_dividend_yield=min_dividend_yield,
        only_fca=only_fca,
        sort_by=sort_by,
        sort_dir=sort_dir,
        page=page,
        page_size=page_size,
    )

    items: list[ScreenerItem] = []
    latest_date: date | None = None
    active_version: str | None = None
    for row in rows:
        as_of = row["as_of_date"]
        if isinstance(as_of, date) and (latest_date is None or as_of > latest_date):
            latest_date = as_of
        if active_version is None and row.get("model_version"):
            active_version = str(row["model_version"])

        items.append(
            ScreenerItem(
                ticker=str(row["ticker"]),
                company_name=str(row["company_name"]),
                sector=str(row["sector"]) if row.get("sector") is not None else None,
                sub_sector=str(row["sub_sector"]) if row.get("sub_sector") is not None else None,
                listing_board=(
                    str(row["listing_board"]) if row.get("listing_board") is not None else None
                ),
                special_notations=[str(n) for n in (row.get("special_notations") or [])],
                as_of_date=as_of,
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
                model_version=str(row.get("model_version") or "rule-baseline-v0"),
            )
        )

    total_pages = max(1, math.ceil(total / page_size)) if total > 0 else 0
    return ScreenerResponse(
        items=items,
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages,
        sectors=sectors,
        as_of_date=latest_date,
        model_version=active_version,
    )


@router.get("/screener/recommendations", response_model=PortfolioRecommendationsResponse)
async def get_screener_recommendations(
    request: Request,
    tickers: Annotated[
        str | None,
        Query(
            max_length=256,
            description="Optional comma-separated watched IDX tickers (e.g. BBCA,BBRI,BMRI)",
        ),
    ] = None,
    risk_profile: Annotated[RiskProfile, Query()] = "BALANCED",
    limit: Annotated[int, Query(ge=1, le=20)] = 5,
) -> PortfolioRecommendationsResponse:
    """Analyze a custom ticker basket (or cold start) & recommend diversifying IDX candidates."""
    repo: ApiRepositoryProtocol = request.app.state.repo
    parsed_tickers = [t.strip() for t in (tickers or "").split(",") if t.strip()][:25]
    return await build_portfolio_recommendations_from_repo(
        repo,
        watched_tickers=parsed_tickers,
        risk_profile=risk_profile,
        limit=limit,
        source="custom_tickers" if parsed_tickers else "cold_start",
    )
