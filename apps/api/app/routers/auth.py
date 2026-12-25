"""Rate-limited email + password authentication endpoints for Arthala ID."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

import structlog
from fastapi import APIRouter, Depends, HTTPException, Request, status

from apps.api.app.core.config import ApiSettings
from apps.api.app.core.db import ApiRepositoryProtocol, EmailAlreadyExistsError
from apps.api.app.core.security import (
    AuthenticatedUser,
    SlidingWindowRateLimiter,
    create_access_token,
    extract_client_ip,
    get_current_user,
    hash_password,
    verify_password,
)
from apps.api.app.schemas.api import (
    AuthLoginRequest,
    AuthRegisterRequest,
    AuthTokenResponse,
    AuthUserProfile,
)

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

router = APIRouter(prefix="/v1/auth", tags=["auth"])


def _row_to_profile(user_row: dict[str, Any]) -> AuthUserProfile:
    raw_lang = str(user_row.get("preferred_lang") or "en").lower()
    lang: Literal["en", "id"] = "id" if raw_lang == "id" else "en"
    raw_tier = str(user_row.get("plan_tier") or "FREE").upper()
    tier: Literal["FREE", "PRO"] = "PRO" if raw_tier == "PRO" else "FREE"
    pro_expires = user_row.get("pro_expires_at")

    is_pro_active = False
    if tier == "PRO":
        if pro_expires is None:
            is_pro_active = True
        elif isinstance(pro_expires, datetime):
            exp_utc = (
                pro_expires if pro_expires.tzinfo is not None else pro_expires.replace(tzinfo=UTC)
            )
            is_pro_active = exp_utc > datetime.now(tz=UTC)

    return AuthUserProfile(
        id=str(user_row["id"]),
        email=str(user_row["email"]),
        full_name=str(user_row["full_name"]) if user_row.get("full_name") is not None else None,
        preferred_lang=lang,
        plan_tier=tier,
        is_pro_active=is_pro_active,
        pro_expires_at=pro_expires,
        telegram_connected=user_row.get("telegram_chat_id") is not None,
    )


def _enforce_rate_limit(request: Request, action: str) -> None:
    limiter: SlidingWindowRateLimiter | None = getattr(
        request.app.state,
        "auth_rate_limiter",
        None,
    )
    if limiter is None:
        return
    ip = extract_client_ip(request)
    allowed, retry_after = limiter.check_and_record(f"{action}:{ip}")
    if not allowed:
        logger.warning("api.auth_rate_limited", action=action, client_ip=ip)
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many authentication attempts. Please try again shortly.",
            headers={"Retry-After": str(retry_after)},
        )


def _issue_token_response(
    *,
    user_row: dict[str, Any],
    settings: ApiSettings,
) -> AuthTokenResponse:
    profile = _row_to_profile(user_row)
    token = create_access_token(
        user_id=profile.id,
        email=profile.email,
        secret=settings.api_jwt_secret,
        issuer=settings.api_jwt_issuer,
        expires_in_seconds=settings.api_jwt_expires_seconds,
    )
    return AuthTokenResponse(
        access_token=token,
        expires_in_seconds=settings.api_jwt_expires_seconds,
        user=profile,
    )


@router.post("/register", response_model=AuthTokenResponse, status_code=status.HTTP_201_CREATED)
async def register_user(
    payload: AuthRegisterRequest,
    request: Request,
) -> AuthTokenResponse:
    """Create a new ``FREE`` Arthala ID investor account and issue a Bearer JWT."""
    _enforce_rate_limit(request, "register")

    settings: ApiSettings = request.app.state.settings
    repo: ApiRepositoryProtocol = request.app.state.repo

    existing = await repo.get_user_by_email(payload.email)
    if existing is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="An account with this email already exists. Please sign in instead.",
        )

    pw_hash = await asyncio.to_thread(hash_password, payload.password)
    try:
        user_row = await repo.create_user(
            email=payload.email,
            password_hash=pw_hash,
            full_name=payload.full_name,
            preferred_lang=payload.preferred_lang,
        )
    except EmailAlreadyExistsError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="An account with this email already exists. Please sign in instead.",
        ) from exc

    logger.info("api.auth_user_registered", user_id=user_row["id"])
    return _issue_token_response(user_row=user_row, settings=settings)


@router.post("/login", response_model=AuthTokenResponse)
async def login_user(
    payload: AuthLoginRequest,
    request: Request,
) -> AuthTokenResponse:
    """Verify email + password credentials and return a signed HS256 Bearer JWT."""
    _enforce_rate_limit(request, "login")

    settings: ApiSettings = request.app.state.settings
    repo: ApiRepositoryProtocol = request.app.state.repo

    user_row = await repo.get_user_by_email(payload.email)
    stored_hash = (
        str(user_row["password_hash"])
        if user_row is not None and user_row.get("password_hash")
        else None
    )
    password_ok = await asyncio.to_thread(verify_password, payload.password, stored_hash)
    if user_row is None or not password_ok:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid email or password",
        )

    logger.info("api.auth_user_logged_in", user_id=user_row["id"])
    return _issue_token_response(user_row=user_row, settings=settings)


@router.get("/me", response_model=AuthUserProfile)
async def get_authenticated_profile(
    current_user: Annotated[AuthenticatedUser, Depends(get_current_user)],
) -> AuthUserProfile:
    """Return the active investor profile and live Telegram connection state."""
    return AuthUserProfile(
        id=current_user.id,
        email=current_user.email,
        full_name=current_user.full_name,
        preferred_lang=current_user.preferred_lang,
        plan_tier=current_user.plan_tier,
        is_pro_active=current_user.is_pro_active,
        pro_expires_at=current_user.pro_expires_at,
        telegram_connected=current_user.telegram_chat_id is not None,
    )
