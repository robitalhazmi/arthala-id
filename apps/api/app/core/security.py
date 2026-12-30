"""HS256 Bearer JWT authentication, scrypt password hashing, rate limiting & tier guardrails."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time
from collections import deque
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Literal

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel

from apps.api.app.core.config import ApiSettings

FREE_WATCHLIST_MAX_TICKERS = 5
_SCRYPT_N = 16_384  # 16 MiB working RAM (128 * N * r), safe for 450m Coolify API container.
_SCRYPT_R = 8
_SCRYPT_P = 1
_SCRYPT_DKLEN = 32
_SCRYPT_MAXMEM = 32 * 1024 * 1024
_DUMMY_SCRYPT_SALT = b"arthala-dummy-16"
_bearer_scheme = HTTPBearer(auto_error=False)


class AuthenticatedUser(BaseModel):
    """Authenticated Arthala ID user resolved from Bearer JWT + Neon ``users`` row."""

    id: str
    email: str
    full_name: str | None = None
    preferred_lang: Literal["en", "id"] = "en"
    telegram_chat_id: int | None = None
    plan_tier: Literal["FREE", "PRO"] = "FREE"
    pro_expires_at: datetime | None = None

    @property
    def is_pro_active(self) -> bool:
        """Return ``True`` when the user holds an active, unexpired PRO subscription."""
        if self.plan_tier != "PRO":
            return False
        if self.pro_expires_at is None:
            return True
        now = datetime.now(tz=UTC)
        exp = (
            self.pro_expires_at
            if self.pro_expires_at.tzinfo is not None
            else self.pro_expires_at.replace(tzinfo=UTC)
        )
        return exp > now

    @property
    def watchlist_limit(self) -> int | None:
        """Return max watchlist tickers (``5`` for FREE, ``None`` / unlimited for PRO)."""
        return None if self.is_pro_active else FREE_WATCHLIST_MAX_TICKERS


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(encoded: str) -> bytes:
    padding = "=" * (-len(encoded) % 4)
    return base64.urlsafe_b64decode(encoded + padding)


def create_access_token(
    *,
    user_id: str,
    email: str,
    secret: str,
    issuer: str = "arthala-id",
    expires_in_seconds: int = 3600,
) -> str:
    """Create a compact HS256 JWT signed with ``secret`` (stdlib-only, zero extra deps)."""
    now = datetime.now(tz=UTC)
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {
        "sub": user_id,
        "email": email,
        "iss": issuer,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(seconds=expires_in_seconds)).timestamp()),
    }
    head_b64 = _b64url_encode(json.dumps(header, separators=(",", ":")).encode("utf-8"))
    body_b64 = _b64url_encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
    signing_input = f"{head_b64}.{body_b64}".encode("ascii")
    sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    return f"{head_b64}.{body_b64}.{_b64url_encode(sig)}"


def decode_access_token(
    token: str,
    *,
    secret: str,
    issuer: str = "arthala-id",
) -> dict[str, Any]:
    """Verify HS256 signature, issuer, and expiry of a Bearer JWT."""
    parts = token.strip().split(".")
    if len(parts) != 3:
        raise ValueError("Malformed JWT token")

    head_b64, body_b64, sig_b64 = parts
    try:
        header = json.loads(_b64url_decode(head_b64).decode("utf-8"))
        payload = json.loads(_b64url_decode(body_b64).decode("utf-8"))
        provided_sig = _b64url_decode(sig_b64)
    except Exception as exc:
        raise ValueError("Invalid JWT encoding") from exc

    if not isinstance(header, dict) or header.get("alg") != "HS256":
        raise ValueError("Unsupported JWT algorithm")
    if not isinstance(payload, dict):
        raise ValueError("Invalid JWT payload")

    signing_input = f"{head_b64}.{body_b64}".encode("ascii")
    expected_sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    if not hmac.compare_digest(provided_sig, expected_sig):
        raise ValueError("Invalid JWT signature")

    exp = payload.get("exp")
    if not isinstance(exp, (int, float)) or datetime.now(tz=UTC).timestamp() >= float(exp):
        raise ValueError("JWT token expired")

    if issuer and payload.get("iss") != issuer:
        raise ValueError("Invalid JWT issuer")

    sub = str(payload.get("sub", "")).strip()
    if not sub:
        raise ValueError("Missing JWT subject")
    return payload


def generate_telegram_link_token() -> str:
    """Return a URL-safe, single-use token (<= 64 chars) for ``@ArthalaIDBot /start <token>``."""
    return secrets.token_urlsafe(24)


def hash_password(password: str) -> str:
    """Hash a plaintext password using stdlib ``hashlib.scrypt`` (zero extra deps, 16 MiB RAM)."""
    salt = secrets.token_bytes(16)
    derived = hashlib.scrypt(
        password.encode("utf-8"),
        salt=salt,
        n=_SCRYPT_N,
        r=_SCRYPT_R,
        p=_SCRYPT_P,
        maxmem=_SCRYPT_MAXMEM,
        dklen=_SCRYPT_DKLEN,
    )
    return (
        f"scrypt${_SCRYPT_N}${_SCRYPT_R}${_SCRYPT_P}$"
        f"{_b64url_encode(salt)}${_b64url_encode(derived)}"
    )


def verify_password(password: str, encoded_hash: str | None) -> bool:
    """Constant-time verification of ``password`` against an ``scrypt$...`` hash string."""
    if not encoded_hash:
        # Execute a dummy derivation so unknown emails take comparable CPU time.
        hashlib.scrypt(
            password.encode("utf-8"),
            salt=_DUMMY_SCRYPT_SALT,
            n=_SCRYPT_N,
            r=_SCRYPT_R,
            p=_SCRYPT_P,
            maxmem=_SCRYPT_MAXMEM,
            dklen=_SCRYPT_DKLEN,
        )
        return False

    parts = encoded_hash.split("$")
    if len(parts) != 6 or parts[0] != "scrypt":
        return False

    try:
        n_val = int(parts[1])
        r_val = int(parts[2])
        p_val = int(parts[3])
        salt = _b64url_decode(parts[4])
        expected = _b64url_decode(parts[5])
    except Exception:
        return False

    if n_val <= 1 or r_val <= 0 or p_val <= 0 or not salt or not expected:
        return False

    try:
        derived = hashlib.scrypt(
            password.encode("utf-8"),
            salt=salt,
            n=n_val,
            r=r_val,
            p=p_val,
            maxmem=_SCRYPT_MAXMEM,
            dklen=len(expected),
        )
    except ValueError:
        return False

    return hmac.compare_digest(derived, expected)


class SlidingWindowRateLimiter:
    """Bounded-memory in-process sliding-window rate limiter for public auth routes."""

    def __init__(
        self,
        *,
        max_requests: int,
        window_seconds: int,
        max_keys: int = 4096,
    ) -> None:
        self._max_requests = max(1, max_requests)
        self._window_seconds = max(1, window_seconds)
        self._max_keys = max(64, max_keys)
        self._buckets: dict[str, deque[float]] = {}

    def check_and_record(self, key: str, *, now: float | None = None) -> tuple[bool, int]:
        """Return ``(allowed, retry_after_seconds)`` and record the hit when allowed."""
        ts = time.monotonic() if now is None else now
        cutoff = ts - self._window_seconds

        bucket = self._buckets.get(key)
        if bucket is not None:
            while bucket and bucket[0] <= cutoff:
                bucket.popleft()
            if not bucket:
                self._buckets.pop(key, None)
                bucket = None

        if bucket is not None and len(bucket) >= self._max_requests:
            retry_after = max(1, int(bucket[0] + self._window_seconds - ts) + 1)
            return False, retry_after

        if bucket is None:
            if len(self._buckets) >= self._max_keys:
                self._evict_stale(cutoff)
            bucket = deque()
            self._buckets[key] = bucket

        bucket.append(ts)
        return True, 0

    def _evict_stale(self, cutoff: float) -> None:
        expired_keys = [k for k, dq in self._buckets.items() if not dq or dq[-1] <= cutoff]
        for k in expired_keys:
            self._buckets.pop(k, None)
        while len(self._buckets) >= self._max_keys:
            oldest_key = next(iter(self._buckets))
            self._buckets.pop(oldest_key, None)


def extract_client_ip(request: Request) -> str:
    """Resolve the client IP behind Traefik/Coolify reverse proxies."""
    forwarded = request.headers.get("x-forwarded-for", "").strip()
    if forwarded:
        first_hop = forwarded.split(",")[0].strip()
        if first_hop:
            return first_hop
    real_ip = request.headers.get("x-real-ip", "").strip()
    if real_ip:
        return real_ip
    if request.client and request.client.host:
        return request.client.host
    return "unknown"


async def get_current_jwt_user(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer_scheme)],
) -> AuthenticatedUser:
    """Strictly require an HS256 Bearer JWT session (rejects scoped Developer API keys)."""
    if request.headers.get("x-api-key", "").strip():
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Developer API key management requires a user JWT session, not an API key",
        )
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing or invalid Bearer authentication token",
            headers={"WWW-Authenticate": "Bearer"},
        )
    if credentials.credentials.strip().startswith("arth_live_"):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Developer API key management requires a user JWT session, not an API key",
        )

    settings: ApiSettings = request.app.state.settings
    try:
        claims = decode_access_token(
            credentials.credentials,
            secret=settings.api_jwt_secret,
            issuer=settings.api_jwt_issuer,
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=str(exc),
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc

    repo = request.app.state.repo
    user_row = await repo.get_user_by_id(str(claims["sub"]))
    if user_row is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Authenticated user account not found",
            headers={"WWW-Authenticate": "Bearer"},
        )

    raw_lang = str(user_row.get("preferred_lang") or "en").lower()
    lang: Literal["en", "id"] = "id" if raw_lang == "id" else "en"
    raw_tier = str(user_row.get("plan_tier") or "FREE").upper()
    tier: Literal["FREE", "PRO"] = "PRO" if raw_tier == "PRO" else "FREE"

    return AuthenticatedUser(
        id=str(user_row["id"]),
        email=str(user_row["email"]),
        full_name=str(user_row["full_name"]) if user_row.get("full_name") is not None else None,
        preferred_lang=lang,
        telegram_chat_id=int(user_row["telegram_chat_id"])
        if user_row.get("telegram_chat_id") is not None
        else None,
        plan_tier=tier,
        pro_expires_at=user_row.get("pro_expires_at"),
    )


async def get_current_user(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer_scheme)],
) -> AuthenticatedUser:
    """Authenticate either a scoped Developer API key or an HS256 Bearer JWT session."""
    api_key_user: AuthenticatedUser | None = getattr(request.state, "api_key_user", None)
    if api_key_user is not None:
        return api_key_user
    return await get_current_jwt_user(request, credentials)
