"""v2 Pro Developer API Tier management endpoints (``/v1/developer/*``, Task 6.4).

All endpoints strictly require an authenticated user Bearer JWT session
(``get_current_jwt_user``) so scoped API keys can never escalate privileges or mint
additional keys.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, cast

import structlog
from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from apps.api.app.core.config import ApiSettings
from apps.api.app.core.db import ApiRepositoryProtocol
from apps.api.app.core.developer_api import (
    ALL_API_SCOPES,
    API_KEY_LIFECYCLE_TOTAL,
    ApiScope,
    canonicalize_scopes,
    generate_developer_api_key,
    resolve_tier_entitlements,
)
from apps.api.app.core.security import AuthenticatedUser, get_current_jwt_user
from apps.api.app.schemas.api import (
    DeveloperApiKeyCreateRequest,
    DeveloperApiKeyCreateResponse,
    DeveloperApiKeyItem,
    DeveloperApiKeyListResponse,
    DeveloperApiKeyRevokeResponse,
    DeveloperApiScope,
    DeveloperTierLimits,
    DeveloperUsageDailyPoint,
    DeveloperUsageEndpointItem,
    DeveloperUsageResponse,
)

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

router = APIRouter(prefix="/v1/developer", tags=["developer-api"])

_VALID_SCOPES_SET = frozenset(ALL_API_SCOPES)


def _row_to_key_item(row: dict[str, Any]) -> DeveloperApiKeyItem:
    raw_scopes = [str(s) for s in (row.get("scopes") or []) if str(s) in _VALID_SCOPES_SET]
    typed_scopes = cast(list[DeveloperApiScope], raw_scopes)
    return DeveloperApiKeyItem(
        id=str(row["id"]),
        name=str(row["name"]),
        key_prefix=str(row["key_prefix"]),
        scopes=typed_scopes,
        rate_limit_per_min=int(row.get("rate_limit_per_min") or 30),
        daily_quota=int(row.get("daily_quota") or 500),
        is_active=bool(row.get("is_active", True)),
        requests_today=int(row.get("requests_today") or 0),
        total_requests=int(row.get("total_requests") or 0),
        last_used_at=row.get("last_used_at"),
        expires_at=row.get("expires_at"),
        revoked_at=row.get("revoked_at"),
        created_at=row.get("created_at") or datetime.now(tz=UTC),
    )


def _build_curl_example(*, request: Request, api_key: str, scopes: list[ApiScope]) -> str:
    base_url = str(request.base_url).rstrip("/")
    if "screener:read" in scopes:
        return f'curl -H "X-API-Key: {api_key}" "{base_url}/v1/screener?risk_tier=SAFE&page_size=5"'
    if "tickers:read" in scopes:
        return f'curl -H "X-API-Key: {api_key}" "{base_url}/v1/tickers/BBCA"'
    if "dividends:read" in scopes:
        return f'curl -H "X-API-Key: {api_key}" "{base_url}/v1/dividends/calendar?page_size=10"'
    if "watchlist:read" in scopes:
        return f'curl -H "X-API-Key: {api_key}" "{base_url}/v1/watchlist"'
    return (
        f'curl -X POST -H "X-API-Key: {api_key}" -H "Content-Type: application/json" '
        f'-d \'{{"ticker":"BBCA"}}\' "{base_url}/v1/predict/distress"'
    )


@router.get("/keys", response_model=DeveloperApiKeyListResponse)
async def list_developer_api_keys(
    request: Request,
    current_user: Annotated[AuthenticatedUser, Depends(get_current_jwt_user)],
) -> DeveloperApiKeyListResponse:
    """List masked Developer API keys and active FREE/PRO quota entitlements."""
    settings: ApiSettings = request.app.state.settings
    repo: ApiRepositoryProtocol = request.app.state.repo

    entitlements = resolve_tier_entitlements(current_user, settings)
    rows = await repo.list_api_keys(current_user.id)
    active_count = await repo.count_active_api_keys(current_user.id)

    return DeveloperApiKeyListResponse(
        tier=DeveloperTierLimits(
            plan_tier=entitlements.plan_tier,
            is_pro_active=entitlements.is_pro_active,
            max_active_keys=entitlements.max_active_keys,
            active_key_count=active_count,
            rate_limit_per_min=entitlements.rate_limit_per_min,
            daily_quota=entitlements.daily_quota,
            allowed_scopes=list(entitlements.allowed_scopes),
            pro_only_scopes=list(entitlements.pro_only_scopes),
        ),
        keys=[_row_to_key_item(r) for r in rows],
    )


@router.post(
    "/keys",
    response_model=DeveloperApiKeyCreateResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_developer_api_key(
    payload: DeveloperApiKeyCreateRequest,
    request: Request,
    current_user: Annotated[AuthenticatedUser, Depends(get_current_jwt_user)],
) -> DeveloperApiKeyCreateResponse:
    """Issue a new scoped Developer API key (returns plaintext secret once)."""
    settings: ApiSettings = request.app.state.settings
    repo: ApiRepositoryProtocol = request.app.state.repo

    entitlements = resolve_tier_entitlements(current_user, settings)
    scopes = canonicalize_scopes(list(payload.scopes))
    allowed_set = set(entitlements.allowed_scopes)
    disallowed = [s for s in scopes if s not in allowed_set]
    if disallowed:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=(
                f"Scope(s) {', '.join(disallowed)} require an active Arthala ID PRO subscription. "
                "FREE Developer Sandbox keys support read-only scopes only."
            ),
        )

    active_count = await repo.count_active_api_keys(current_user.id)
    if active_count >= entitlements.max_active_keys:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=(
                f"{entitlements.plan_tier} plan active API key limit reached "
                f"({entitlements.max_active_keys} active key(s)). "
                "Revoke an existing key or upgrade to Arthala ID Pro for up to 5 active keys."
            ),
        )

    plaintext_key, key_prefix, key_hash = generate_developer_api_key()
    expires_at = (
        datetime.now(tz=UTC) + timedelta(days=payload.expires_in_days)
        if payload.expires_in_days is not None
        else None
    )
    created_row = await repo.create_api_key(
        user_id=current_user.id,
        name=payload.name,
        key_prefix=key_prefix,
        key_hash=key_hash,
        scopes=list(scopes),
        rate_limit_per_min=entitlements.rate_limit_per_min,
        daily_quota=entitlements.daily_quota,
        expires_at=expires_at,
    )
    API_KEY_LIFECYCLE_TOTAL.labels(action="created", plan_tier=entitlements.plan_tier).inc()
    logger.info(
        "api.developer_key_created",
        user_id=current_user.id,
        key_prefix=key_prefix,
        plan_tier=entitlements.plan_tier,
        scopes=list(scopes),
    )

    return DeveloperApiKeyCreateResponse(
        key=_row_to_key_item(created_row),
        api_key=plaintext_key,
        curl_example=_build_curl_example(request=request, api_key=plaintext_key, scopes=scopes),
    )


@router.delete("/keys/{key_id}", response_model=DeveloperApiKeyRevokeResponse)
async def revoke_developer_api_key(
    key_id: str,
    request: Request,
    current_user: Annotated[AuthenticatedUser, Depends(get_current_jwt_user)],
) -> DeveloperApiKeyRevokeResponse:
    """Immediately revoke an owned Developer API key."""
    settings: ApiSettings = request.app.state.settings
    repo: ApiRepositoryProtocol = request.app.state.repo
    entitlements = resolve_tier_entitlements(current_user, settings)

    revoked = await repo.revoke_api_key(user_id=current_user.id, key_id=key_id)
    if not revoked:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Active API key not found for this account",
        )

    API_KEY_LIFECYCLE_TOTAL.labels(action="revoked", plan_tier=entitlements.plan_tier).inc()
    logger.info("api.developer_key_revoked", user_id=current_user.id, key_id=key_id)
    return DeveloperApiKeyRevokeResponse(revoked=True, key_id=key_id)


@router.get("/usage", response_model=DeveloperUsageResponse)
async def get_developer_api_usage(
    request: Request,
    current_user: Annotated[AuthenticatedUser, Depends(get_current_jwt_user)],
    days: Annotated[int, Query(ge=1, le=90)] = 14,
) -> DeveloperUsageResponse:
    """Return daily usage metering, quota remaining, and endpoint breakdown."""
    settings: ApiSettings = request.app.state.settings
    repo: ApiRepositoryProtocol = request.app.state.repo
    entitlements = resolve_tier_entitlements(current_user, settings)

    summary = await repo.get_developer_usage_summary(user_id=current_user.id, days=days)
    requests_today = int(summary.get("requests_today") or 0)
    daily_remaining = max(0, entitlements.daily_quota - requests_today)

    daily_points: list[DeveloperUsageDailyPoint] = []
    total_reqs = 0
    total_errs = 0
    total_rl = 0
    total_lat_ms = 0.0
    for row in summary.get("daily", []):
        req_cnt = int(row.get("request_count") or 0)
        err_cnt = int(row.get("error_count") or 0)
        rl_cnt = int(row.get("rate_limited_count") or 0)
        lat_sum = float(row.get("total_latency_ms") or 0.0)
        total_reqs += req_cnt
        total_errs += err_cnt
        total_rl += rl_cnt
        total_lat_ms += lat_sum
        daily_points.append(
            DeveloperUsageDailyPoint(
                usage_date=row["usage_date"],
                request_count=req_cnt,
                error_count=err_cnt,
                rate_limited_count=rl_cnt,
                avg_latency_ms=round(lat_sum / req_cnt, 2) if req_cnt > 0 else 0.0,
            )
        )

    endpoint_items: list[DeveloperUsageEndpointItem] = []
    for row in summary.get("by_endpoint", []):
        req_cnt = int(row.get("request_count") or 0)
        err_cnt = int(row.get("error_count") or 0)
        rl_cnt = int(row.get("rate_limited_count") or 0)
        lat_sum = float(row.get("total_latency_ms") or 0.0)
        endpoint_items.append(
            DeveloperUsageEndpointItem(
                endpoint_group=str(row["endpoint_group"]),
                request_count=req_cnt,
                error_count=err_cnt,
                rate_limited_count=rl_cnt,
                avg_latency_ms=round(lat_sum / req_cnt, 2) if req_cnt > 0 else 0.0,
            )
        )

    return DeveloperUsageResponse(
        days=int(summary.get("days") or days),
        plan_tier=entitlements.plan_tier,
        is_pro_active=entitlements.is_pro_active,
        rate_limit_per_min=entitlements.rate_limit_per_min,
        daily_quota=entitlements.daily_quota,
        requests_today=requests_today,
        daily_remaining=daily_remaining,
        total_requests_window=total_reqs,
        total_errors_window=total_errs,
        total_rate_limited_window=total_rl,
        avg_latency_ms=round(total_lat_ms / total_reqs, 2) if total_reqs > 0 else 0.0,
        daily=daily_points,
        by_endpoint=endpoint_items,
        generated_at_utc=datetime.now(tz=UTC),
    )
