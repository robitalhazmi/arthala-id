"""Authenticated personal watchlist & Telegram link token endpoints."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from apps.api.app.core.config import ApiSettings
from apps.api.app.core.db import ApiRepositoryProtocol, normalize_ticker_symbol
from apps.api.app.core.security import (
    AuthenticatedUser,
    generate_telegram_link_token,
    get_current_user,
)
from apps.api.app.ml.recommender import build_portfolio_recommendations_from_repo
from apps.api.app.schemas.api import (
    PortfolioRecommendationsResponse,
    RiskProfile,
    RiskTier,
    TelegramLinkResponse,
    WatchlistDeleteResponse,
    WatchlistItem,
    WatchlistResponse,
    WatchlistUpsertRequest,
)

router = APIRouter(prefix="/v1/watchlist", tags=["watchlist"])


def _opt_float(val: Any) -> float | None:
    return float(val) if val is not None else None


def _opt_risk_tier(val: Any) -> RiskTier | None:
    raw = str(val).strip().upper() if val is not None else ""
    if raw == "SAFE":
        return "SAFE"
    if raw == "WATCH":
        return "WATCH"
    if raw == "HIGH_RISK":
        return "HIGH_RISK"
    return None


def _row_to_item(row: dict[str, Any]) -> WatchlistItem:
    return WatchlistItem(
        ticker=str(row["ticker"]),
        company_name=str(row["company_name"]),
        sector=str(row["sector"]) if row.get("sector") is not None else None,
        alert_on_disclosure=bool(row.get("alert_on_disclosure", True)),
        alert_on_anomaly=bool(row.get("alert_on_anomaly", True)),
        alert_on_dividend=bool(row.get("alert_on_dividend", True)),
        alert_on_risk_shift=bool(row.get("alert_on_risk_shift", True)),
        created_at=row.get("created_at"),
        as_of_date=row.get("as_of_date"),
        close_price=_opt_float(row.get("close_price")),
        daily_change_pct=_opt_float(row.get("daily_change_pct")),
        dividend_yield_pct=_opt_float(row.get("dividend_yield_pct")),
        distress_prob=_opt_float(row.get("distress_prob")),
        risk_tier=_opt_risk_tier(row.get("risk_tier")),
    )


@router.get("", response_model=WatchlistResponse)
async def get_user_watchlist(
    request: Request,
    current_user: Annotated[AuthenticatedUser, Depends(get_current_user)],
) -> WatchlistResponse:
    """List authenticated user's watched IDX tickers and subscription quota."""
    repo: ApiRepositoryProtocol = request.app.state.repo
    rows = await repo.get_watchlist(current_user.id)
    return WatchlistResponse(
        plan_tier=current_user.plan_tier,
        is_pro_active=current_user.is_pro_active,
        pro_expires_at=current_user.pro_expires_at,
        watchlist_limit=current_user.watchlist_limit,
        telegram_connected=current_user.telegram_chat_id is not None,
        items=[_row_to_item(r) for r in rows],
    )


@router.get("/recommendations", response_model=PortfolioRecommendationsResponse)
async def get_watchlist_recommendations(
    request: Request,
    current_user: Annotated[AuthenticatedUser, Depends(get_current_user)],
    risk_profile: Annotated[RiskProfile, Query()] = "BALANCED",
    limit: Annotated[int, Query(ge=1, le=20)] = 5,
) -> PortfolioRecommendationsResponse:
    """Analyze synced watchlist sector concentration & recommend diversifying IDX candidates."""
    repo: ApiRepositoryProtocol = request.app.state.repo
    watched_rows = await repo.get_watchlist(current_user.id)
    watched_tickers = [str(row["ticker"]) for row in watched_rows if row.get("ticker")]
    return await build_portfolio_recommendations_from_repo(
        repo,
        watched_tickers=watched_tickers,
        risk_profile=risk_profile,
        limit=limit,
        source="watchlist" if watched_tickers else "cold_start",
    )


@router.post("", response_model=WatchlistItem, status_code=status.HTTP_201_CREATED)
async def add_or_update_watchlist(
    payload: WatchlistUpsertRequest,
    request: Request,
    current_user: Annotated[AuthenticatedUser, Depends(get_current_user)],
) -> WatchlistItem:
    """Add or update a ticker in the user's watchlist (enforces FREE 5-ticker cap)."""
    ticker = normalize_ticker_symbol(payload.ticker)
    if not ticker:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid ticker symbol",
        )

    repo: ApiRepositoryProtocol = request.app.state.repo
    if not await repo.ticker_exists(ticker):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Ticker '{ticker}' not found",
        )

    already_watched = await repo.is_ticker_in_watchlist(current_user.id, ticker)
    limit = current_user.watchlist_limit
    if not already_watched and limit is not None:
        current_count = await repo.count_watchlist(current_user.id)
        if current_count >= limit:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=(
                    f"FREE plan watchlist limit reached ({limit} tickers). "
                    "Upgrade to Arthala ID Pro for unlimited tickers and real-time alerts."
                ),
            )

    row = await repo.upsert_watchlist_item(
        user_id=current_user.id,
        ticker=ticker,
        alert_on_disclosure=payload.alert_on_disclosure,
        alert_on_anomaly=payload.alert_on_anomaly,
        alert_on_dividend=payload.alert_on_dividend,
        alert_on_risk_shift=payload.alert_on_risk_shift,
    )
    return _row_to_item(row)


@router.delete("/{symbol}", response_model=WatchlistDeleteResponse)
async def remove_from_watchlist(
    symbol: str,
    request: Request,
    current_user: Annotated[AuthenticatedUser, Depends(get_current_user)],
) -> WatchlistDeleteResponse:
    """Remove a ticker from the authenticated user's watchlist."""
    ticker = normalize_ticker_symbol(symbol)
    repo: ApiRepositoryProtocol = request.app.state.repo
    deleted = await repo.delete_watchlist_item(user_id=current_user.id, ticker=ticker)
    if not deleted:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Ticker '{ticker}' is not in your watchlist",
        )
    return WatchlistDeleteResponse(deleted=True, ticker=ticker)


@router.post("/telegram-link", response_model=TelegramLinkResponse)
async def issue_telegram_link_token(
    request: Request,
    current_user: Annotated[AuthenticatedUser, Depends(get_current_user)],
) -> TelegramLinkResponse:
    """Issue a single-use short-TTL linking token for ``@ArthalaIDBot /start <token>``."""
    settings: ApiSettings = request.app.state.settings
    repo: ApiRepositoryProtocol = request.app.state.repo
    token = generate_telegram_link_token()
    await repo.set_telegram_link_token(user_id=current_user.id, token=token)
    bot_username = settings.telegram_bot_username.lstrip("@")
    return TelegramLinkResponse(
        bot_username=bot_username,
        token=token,
        deep_link_url=f"https://t.me/{bot_username}?start={token}",
        expires_in_seconds=settings.telegram_link_token_ttl_seconds,
    )
