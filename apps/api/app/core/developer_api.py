"""v2 Pro Developer API Tier: scoped API keys, sliding-window rate limiting & metering (Task 6.4).

Engineered for the Coolify 1 vCPU / 2 GB VPS budget (``arthala-api`` ``450m``, ``--workers 1``):
- Zero Redis / zero extra runtime containers (+0 MiB VPS RAM).
- SHA-256 hashed high-entropy API keys (``arth_live_<prefix>_<secret>``) verified in constant time.
- Bounded-memory per-key & per-IP sliding-window rate limiter emitting standard ``X-RateLimit-*``
  headers plus ``X-Arthala-Daily-Quota`` / ``X-Arthala-Daily-Remaining`` metering headers.
- Daily rollup usage metering persisted atomically into Neon Postgres ``api_usage_daily``.
"""

from __future__ import annotations

import hashlib
import hmac
import math
import secrets
import time
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

import structlog
from fastapi import Request, Response, status
from fastapi.responses import JSONResponse
from prometheus_client import Counter
from starlette.middleware.base import BaseHTTPMiddleware

from apps.api.app.core.config import ApiSettings
from apps.api.app.core.security import AuthenticatedUser, extract_client_ip

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

API_KEY_PREFIX_TAG = "arth_live_"

ApiScope = Literal[
    "screener:read",
    "tickers:read",
    "dividends:read",
    "predict:write",
    "watchlist:read",
    "watchlist:write",
]

EndpointGroup = Literal[
    "screener",
    "tickers",
    "dividends",
    "predict",
    "watchlist",
    "status",
]

ALL_API_SCOPES: tuple[ApiScope, ...] = (
    "screener:read",
    "tickers:read",
    "dividends:read",
    "predict:write",
    "watchlist:read",
    "watchlist:write",
)

FREE_ALLOWED_SCOPES: frozenset[ApiScope] = frozenset(
    {
        "screener:read",
        "tickers:read",
        "dividends:read",
        "watchlist:read",
    }
)

PRO_ONLY_SCOPES: frozenset[ApiScope] = frozenset(
    {
        "predict:write",
        "watchlist:write",
    }
)

API_DEVELOPER_REQUESTS_TOTAL = Counter(
    "arthala_api_developer_requests_total",
    "Total metered requests authenticated via scoped Developer API keys",
    labelnames=("plan_tier", "endpoint_group", "status_class"),
)
API_RATE_LIMITED_TOTAL = Counter(
    "arthala_api_rate_limited_total",
    "Total HTTP 429 rate-limited or daily-quota-blocked API requests",
    labelnames=("auth_type", "endpoint_group", "reason"),
)
API_KEY_LIFECYCLE_TOTAL = Counter(
    "arthala_api_key_lifecycle_total",
    "Developer API key creation and revocation events",
    labelnames=("action", "plan_tier"),
)


@dataclass(frozen=True, slots=True)
class EndpointPolicy:
    """Metering group and required API key scope for an existing FastAPI v1 route."""

    endpoint_group: EndpointGroup
    required_scope: ApiScope


@dataclass(frozen=True, slots=True)
class TierEntitlements:
    """Effective Developer API tier entitlements derived from the user's active plan."""

    plan_tier: Literal["FREE", "PRO"]
    is_pro_active: bool
    max_active_keys: int
    rate_limit_per_min: int
    daily_quota: int
    allowed_scopes: tuple[ApiScope, ...]
    pro_only_scopes: tuple[ApiScope, ...]


@dataclass(frozen=True, slots=True)
class RateLimitDecision:
    """Outcome of a sliding-window rate-limit check with standard HTTP header metadata."""

    allowed: bool
    limit: int
    remaining: int
    reset_epoch: int
    retry_after_seconds: int


@dataclass(frozen=True, slots=True)
class ApiKeyContext:
    """Verified API key metadata attached to ``request.state.api_key_context``."""

    key_id: str
    key_prefix: str
    name: str
    user_id: str
    scopes: frozenset[str]
    effective_plan_tier: Literal["FREE", "PRO"]
    rate_limit_per_min: int
    daily_quota: int


def generate_developer_api_key() -> tuple[str, str, str]:
    """Generate ``(plaintext_key, key_prefix, sha256_hex_hash)`` with 256-bit entropy."""
    short_id = secrets.token_hex(4)
    secret_part = secrets.token_urlsafe(32)
    key_prefix = f"{API_KEY_PREFIX_TAG}{short_id}"
    plaintext = f"{key_prefix}_{secret_part}"
    return plaintext, key_prefix, hash_developer_api_key(plaintext)


def hash_developer_api_key(plaintext_key: str) -> str:
    """Return lowercase SHA-256 hex digest (64 chars) of a developer API key."""
    return hashlib.sha256(plaintext_key.strip().encode("utf-8")).hexdigest()


def is_developer_api_key(raw_token: str | None) -> bool:
    """Return ``True`` when ``raw_token`` matches the Arthala developer API key format."""
    if not raw_token:
        return False
    cleaned = raw_token.strip()
    return cleaned.startswith(API_KEY_PREFIX_TAG) and len(cleaned) >= 24


def extract_api_key_from_request(request: Request) -> str | None:
    """Extract a developer API key from ``X-API-Key`` or ``Authorization: Bearer arth_live_...``."""
    header_key = request.headers.get("x-api-key", "").strip()
    if header_key:
        return header_key

    auth_header = request.headers.get("authorization", "").strip()
    if auth_header.lower().startswith("bearer "):
        candidate = auth_header[7:].strip()
        if candidate.startswith(API_KEY_PREFIX_TAG):
            return candidate
    return None


def resolve_tier_entitlements(
    user: AuthenticatedUser,
    settings: ApiSettings,
) -> TierEntitlements:
    """Return active Developer API entitlements for ``user`` (FREE sandbox vs PRO tier)."""
    if user.is_pro_active:
        return TierEntitlements(
            plan_tier="PRO",
            is_pro_active=True,
            max_active_keys=settings.api_pro_max_active_keys,
            rate_limit_per_min=settings.api_pro_key_rate_limit_per_min,
            daily_quota=settings.api_pro_key_daily_quota,
            allowed_scopes=ALL_API_SCOPES,
            pro_only_scopes=tuple(s for s in ALL_API_SCOPES if s in PRO_ONLY_SCOPES),
        )
    return TierEntitlements(
        plan_tier="FREE",
        is_pro_active=False,
        max_active_keys=settings.api_free_max_active_keys,
        rate_limit_per_min=settings.api_free_key_rate_limit_per_min,
        daily_quota=settings.api_free_key_daily_quota,
        allowed_scopes=tuple(s for s in ALL_API_SCOPES if s in FREE_ALLOWED_SCOPES),
        pro_only_scopes=tuple(s for s in ALL_API_SCOPES if s in PRO_ONLY_SCOPES),
    )


def canonicalize_scopes(requested: list[ApiScope]) -> list[ApiScope]:
    """Deduplicate scopes while preserving deterministic canonical ordering."""
    seen = set(requested)
    return [scope for scope in ALL_API_SCOPES if scope in seen]


def resolve_endpoint_policy(method: str, path: str) -> EndpointPolicy | None:
    """Map an HTTP method + path to its metering group & required API key scope."""
    verb = method.upper()
    if verb == "OPTIONS":
        return None
    cleaned = path.rstrip("/") or "/"

    if cleaned in ("/v1/screener", "/v1/screener/recommendations") and verb == "GET":
        return EndpointPolicy(endpoint_group="screener", required_scope="screener:read")
    if cleaned == "/v1/status" and verb == "GET":
        return EndpointPolicy(endpoint_group="status", required_scope="screener:read")
    if cleaned.startswith("/v1/tickers/") and verb == "GET":
        return EndpointPolicy(endpoint_group="tickers", required_scope="tickers:read")
    if cleaned == "/v1/dividends/calendar" and verb == "GET":
        return EndpointPolicy(endpoint_group="dividends", required_scope="dividends:read")
    if cleaned == "/v1/predict/distress" and verb == "POST":
        return EndpointPolicy(endpoint_group="predict", required_scope="predict:write")
    if cleaned in ("/v1/watchlist", "/v1/watchlist/recommendations") and verb == "GET":
        return EndpointPolicy(endpoint_group="watchlist", required_scope="watchlist:read")
    if cleaned == "/v1/watchlist" and verb == "POST":
        return EndpointPolicy(endpoint_group="watchlist", required_scope="watchlist:write")
    if cleaned == "/v1/watchlist/telegram-link" and verb == "POST":
        return EndpointPolicy(endpoint_group="watchlist", required_scope="watchlist:write")
    if cleaned.startswith("/v1/watchlist/") and verb == "DELETE":
        return EndpointPolicy(endpoint_group="watchlist", required_scope="watchlist:write")
    return None


class TieredSlidingWindowRateLimiter:
    """Bounded-memory sliding-window rate limiter supporting per-key dynamic limits."""

    def __init__(self, *, max_keys: int = 4096) -> None:
        self._max_keys = max(64, max_keys)
        self._buckets: dict[str, deque[float]] = {}

    def check_and_record(
        self,
        key: str,
        *,
        limit: int,
        window_seconds: int = 60,
        now_monotonic: float | None = None,
        now_epoch: float | None = None,
    ) -> RateLimitDecision:
        """Evaluate and record one request against ``limit`` per ``window_seconds``."""
        effective_limit = max(1, limit)
        effective_window = max(1, window_seconds)
        mono = time.monotonic() if now_monotonic is None else now_monotonic
        epoch = time.time() if now_epoch is None else now_epoch
        cutoff = mono - effective_window

        bucket = self._buckets.get(key)
        if bucket is not None:
            while bucket and bucket[0] <= cutoff:
                bucket.popleft()
            if not bucket:
                self._buckets.pop(key, None)
                bucket = None

        if bucket is not None and len(bucket) >= effective_limit:
            wait_sec = max(1, math.ceil(bucket[0] + effective_window - mono))
            return RateLimitDecision(
                allowed=False,
                limit=effective_limit,
                remaining=0,
                reset_epoch=int(epoch + wait_sec),
                retry_after_seconds=wait_sec,
            )

        if bucket is None:
            if len(self._buckets) >= self._max_keys:
                self._evict_stale(cutoff)
            bucket = deque()
            self._buckets[key] = bucket

        bucket.append(mono)
        remaining = max(0, effective_limit - len(bucket))
        oldest_reset = max(1, math.ceil(bucket[0] + effective_window - mono))
        return RateLimitDecision(
            allowed=True,
            limit=effective_limit,
            remaining=remaining,
            reset_epoch=int(epoch + oldest_reset),
            retry_after_seconds=0,
        )

    def _evict_stale(self, cutoff: float) -> None:
        expired = [k for k, dq in self._buckets.items() if not dq or dq[-1] <= cutoff]
        for k in expired:
            self._buckets.pop(k, None)
        while len(self._buckets) >= self._max_keys:
            oldest_key = next(iter(self._buckets))
            self._buckets.pop(oldest_key, None)


def _apply_rate_limit_headers(
    response: Response,
    *,
    decision: RateLimitDecision,
    daily_quota: int | None = None,
    daily_remaining: int | None = None,
    key_prefix: str | None = None,
) -> None:
    response.headers["X-RateLimit-Limit"] = str(decision.limit)
    response.headers["X-RateLimit-Remaining"] = str(decision.remaining)
    response.headers["X-RateLimit-Reset"] = str(decision.reset_epoch)
    if decision.retry_after_seconds > 0:
        response.headers["Retry-After"] = str(decision.retry_after_seconds)
    if daily_quota is not None:
        response.headers["X-Arthala-Daily-Quota"] = str(daily_quota)
    if daily_remaining is not None:
        response.headers["X-Arthala-Daily-Remaining"] = str(max(0, daily_remaining))
    if key_prefix:
        response.headers["X-Arthala-Key-Prefix"] = key_prefix


def _seconds_until_utc_midnight(now_utc: datetime) -> int:
    tomorrow = datetime(
        now_utc.year,
        now_utc.month,
        now_utc.day,
        tzinfo=UTC,
    )
    elapsed = (now_utc - tomorrow).total_seconds()
    return max(1, int(86400 - elapsed))


def _row_to_authenticated_user(row: dict[str, Any]) -> AuthenticatedUser:
    raw_lang = str(row.get("user_preferred_lang") or "en").lower()
    lang: Literal["en", "id"] = "id" if raw_lang == "id" else "en"
    raw_tier = str(row.get("user_plan_tier") or "FREE").upper()
    tier: Literal["FREE", "PRO"] = "PRO" if raw_tier == "PRO" else "FREE"
    return AuthenticatedUser(
        id=str(row["user_id"]),
        email=str(row["user_email"]),
        full_name=(str(row["user_full_name"]) if row.get("user_full_name") is not None else None),
        preferred_lang=lang,
        telegram_chat_id=(
            int(row["user_telegram_chat_id"])
            if row.get("user_telegram_chat_id") is not None
            else None
        ),
        plan_tier=tier,
        pro_expires_at=row.get("user_pro_expires_at"),
    )


def _is_key_expired(expires_at: datetime | None, now_utc: datetime) -> bool:
    if expires_at is None:
        return False
    exp_utc = expires_at if expires_at.tzinfo is not None else expires_at.replace(tzinfo=UTC)
    return exp_utc <= now_utc


class DeveloperApiMiddleware(BaseHTTPMiddleware):
    """Enforce scoped API keys, sliding-window rate limits, and daily usage metering."""

    async def dispatch(
        self,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        policy = resolve_endpoint_policy(request.method, request.url.path)
        if policy is None:
            return await call_next(request)

        settings: ApiSettings = request.app.state.settings
        limiter: TieredSlidingWindowRateLimiter = request.app.state.api_rate_limiter
        raw_api_key = extract_api_key_from_request(request)

        if raw_api_key is None:
            return await self._handle_public_or_jwt_request(
                request=request,
                call_next=call_next,
                policy=policy,
                settings=settings,
                limiter=limiter,
            )

        return await self._handle_api_key_request(
            request=request,
            call_next=call_next,
            raw_api_key=raw_api_key,
            policy=policy,
            settings=settings,
            limiter=limiter,
        )

    async def _handle_public_or_jwt_request(
        self,
        *,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
        policy: EndpointPolicy,
        settings: ApiSettings,
        limiter: TieredSlidingWindowRateLimiter,
    ) -> Response:
        ip = extract_client_ip(request)
        has_bearer = request.headers.get("authorization", "").lower().startswith("bearer ")
        limit = (
            max(
                settings.api_public_rate_limit_max_requests,
                settings.api_pro_key_rate_limit_per_min,
            )
            if has_bearer
            else settings.api_public_rate_limit_max_requests
        )
        bucket_key = f"jwt_ip:{ip}" if has_bearer else f"pub_ip:{ip}"
        decision = limiter.check_and_record(
            bucket_key,
            limit=limit,
            window_seconds=settings.api_public_rate_limit_window_seconds,
        )
        if not decision.allowed:
            API_RATE_LIMITED_TOTAL.labels(
                auth_type="jwt" if has_bearer else "public_ip",
                endpoint_group=policy.endpoint_group,
                reason="per_minute",
            ).inc()
            logger.warning(
                "api.rate_limited",
                auth_type="jwt" if has_bearer else "public_ip",
                endpoint_group=policy.endpoint_group,
                client_ip=ip,
                retry_after=decision.retry_after_seconds,
            )
            resp = JSONResponse(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                content={
                    "detail": (
                        "Rate limit exceeded for this IP address. "
                        "Use a scoped Arthala ID Pro Developer API key for higher throughput."
                    )
                },
            )
            _apply_rate_limit_headers(resp, decision=decision)
            return resp

        response = await call_next(request)
        _apply_rate_limit_headers(response, decision=decision)
        return response

    async def _handle_api_key_request(
        self,
        *,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
        raw_api_key: str,
        policy: EndpointPolicy,
        settings: ApiSettings,
        limiter: TieredSlidingWindowRateLimiter,
    ) -> Response:
        if not is_developer_api_key(raw_api_key):
            return JSONResponse(
                status_code=status.HTTP_401_UNAUTHORIZED,
                content={"detail": "Invalid Arthala ID API key format"},
                headers={"WWW-Authenticate": "Bearer"},
            )

        repo = request.app.state.repo
        key_hash = hash_developer_api_key(raw_api_key)
        try:
            key_row = await repo.get_api_key_by_hash(key_hash)
        except Exception as exc:
            logger.warning("api.developer_key_lookup_failed", error=str(exc))
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content={"detail": "Developer API key store temporarily unavailable"},
            )

        if key_row is None or not hmac.compare_digest(str(key_row.get("key_hash") or ""), key_hash):
            return JSONResponse(
                status_code=status.HTTP_401_UNAUTHORIZED,
                content={"detail": "Invalid or unrecognized API key"},
                headers={"WWW-Authenticate": "Bearer"},
            )

        now_utc = datetime.now(tz=UTC)
        if not bool(key_row.get("is_active", False)) or key_row.get("revoked_at") is not None:
            return JSONResponse(
                status_code=status.HTTP_401_UNAUTHORIZED,
                content={"detail": "API key has been revoked"},
                headers={"WWW-Authenticate": "Bearer"},
            )

        if _is_key_expired(key_row.get("expires_at"), now_utc):
            return JSONResponse(
                status_code=status.HTTP_401_UNAUTHORIZED,
                content={"detail": "API key has expired"},
                headers={"WWW-Authenticate": "Bearer"},
            )

        owner = _row_to_authenticated_user(key_row)
        entitlements = resolve_tier_entitlements(owner, settings)
        key_scopes = frozenset(str(s) for s in (key_row.get("scopes") or []))

        if policy.required_scope not in key_scopes:
            return JSONResponse(
                status_code=status.HTTP_403_FORBIDDEN,
                content={
                    "detail": (
                        f"API key missing required scope '{policy.required_scope}' "
                        f"for {request.method.upper()} {request.url.path}."
                    )
                },
            )

        if policy.required_scope in PRO_ONLY_SCOPES and not entitlements.is_pro_active:
            return JSONResponse(
                status_code=status.HTTP_403_FORBIDDEN,
                content={
                    "detail": (
                        f"Scope '{policy.required_scope}' requires an active Arthala ID PRO plan."
                    )
                },
            )

        key_id = str(key_row["id"])
        key_prefix = str(key_row["key_prefix"])
        effective_rpm = min(
            max(1, int(key_row.get("rate_limit_per_min") or entitlements.rate_limit_per_min)),
            entitlements.rate_limit_per_min,
        )
        effective_daily_quota = min(
            max(1, int(key_row.get("daily_quota") or entitlements.daily_quota)),
            entitlements.daily_quota,
        )

        # 1. Per-minute sliding-window rate limit check.
        decision = limiter.check_and_record(
            f"api_key:{key_id}",
            limit=effective_rpm,
            window_seconds=60,
        )
        today_utc = now_utc.date()
        if not decision.allowed:
            API_RATE_LIMITED_TOTAL.labels(
                auth_type=f"api_key_{entitlements.plan_tier.lower()}",
                endpoint_group=policy.endpoint_group,
                reason="per_minute",
            ).inc()
            await self._safe_record_usage(
                repo=repo,
                api_key_id=key_id,
                usage_date=today_utc,
                endpoint_group=policy.endpoint_group,
                is_error=True,
                is_rate_limited=True,
                latency_ms=0.0,
            )
            resp = JSONResponse(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                content={
                    "detail": (
                        f"API key per-minute rate limit exceeded ({effective_rpm} req/min). "
                        "Retry after the window resets or upgrade to Arthala ID Pro."
                    )
                },
            )
            _apply_rate_limit_headers(
                resp,
                decision=decision,
                daily_quota=effective_daily_quota,
                key_prefix=key_prefix,
            )
            return resp

        # 2. Daily quota metering check.
        try:
            used_today = await repo.get_api_key_daily_usage_count(
                api_key_id=key_id,
                usage_date=today_utc,
            )
        except Exception as exc:
            logger.warning("api.daily_quota_check_failed", key_prefix=key_prefix, error=str(exc))
            used_today = 0

        if used_today >= effective_daily_quota:
            retry_midnight = _seconds_until_utc_midnight(now_utc)
            API_RATE_LIMITED_TOTAL.labels(
                auth_type=f"api_key_{entitlements.plan_tier.lower()}",
                endpoint_group=policy.endpoint_group,
                reason="daily_quota",
            ).inc()
            await self._safe_record_usage(
                repo=repo,
                api_key_id=key_id,
                usage_date=today_utc,
                endpoint_group=policy.endpoint_group,
                is_error=True,
                is_rate_limited=True,
                latency_ms=0.0,
            )
            blocked_decision = RateLimitDecision(
                allowed=False,
                limit=decision.limit,
                remaining=decision.remaining,
                reset_epoch=int(now_utc.timestamp()) + retry_midnight,
                retry_after_seconds=retry_midnight,
            )
            resp = JSONResponse(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                content={
                    "detail": (
                        f"API key daily quota exceeded ({effective_daily_quota} requests/day). "
                        "Quota resets at 00:00 UTC or upgrade to Arthala ID Pro for 10,000 req/day."
                    )
                },
            )
            _apply_rate_limit_headers(
                resp,
                decision=blocked_decision,
                daily_quota=effective_daily_quota,
                daily_remaining=0,
                key_prefix=key_prefix,
            )
            return resp

        request.state.api_key_user = owner
        request.state.api_key_context = ApiKeyContext(
            key_id=key_id,
            key_prefix=key_prefix,
            name=str(key_row.get("name") or ""),
            user_id=owner.id,
            scopes=key_scopes,
            effective_plan_tier=entitlements.plan_tier,
            rate_limit_per_min=effective_rpm,
            daily_quota=effective_daily_quota,
        )

        started = time.perf_counter()
        response = await call_next(request)
        elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)

        status_class = f"{response.status_code // 100}xx"
        API_DEVELOPER_REQUESTS_TOTAL.labels(
            plan_tier=entitlements.plan_tier,
            endpoint_group=policy.endpoint_group,
            status_class=status_class,
        ).inc()

        await self._safe_record_usage(
            repo=repo,
            api_key_id=key_id,
            usage_date=today_utc,
            endpoint_group=policy.endpoint_group,
            is_error=response.status_code >= 400,
            is_rate_limited=False,
            latency_ms=elapsed_ms,
        )
        _apply_rate_limit_headers(
            response,
            decision=decision,
            daily_quota=effective_daily_quota,
            daily_remaining=max(0, effective_daily_quota - (used_today + 1)),
            key_prefix=key_prefix,
        )
        return response

    async def _safe_record_usage(
        self,
        *,
        repo: Any,
        api_key_id: str,
        usage_date: Any,
        endpoint_group: EndpointGroup,
        is_error: bool,
        is_rate_limited: bool,
        latency_ms: float,
    ) -> None:
        try:
            await repo.record_api_usage(
                api_key_id=api_key_id,
                usage_date=usage_date,
                endpoint_group=endpoint_group,
                is_error=is_error,
                is_rate_limited=is_rate_limited,
                latency_ms=latency_ms,
            )
        except Exception as exc:
            logger.warning(
                "api.developer_usage_record_failed",
                api_key_id=api_key_id,
                endpoint_group=endpoint_group,
                error=str(exc),
            )
