"""Offline unit & FastAPI integration tests for v2 Pro Developer API Tier (Task 6.4)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from fastapi.testclient import TestClient

from apps.api.app.core.config import ApiSettings
from apps.api.app.core.developer_api import (
    TieredSlidingWindowRateLimiter,
    generate_developer_api_key,
    hash_developer_api_key,
    is_developer_api_key,
    resolve_endpoint_policy,
)
from apps.api.app.core.security import create_access_token
from apps.api.app.main import create_app
from apps.api.app.ml.model_loader import DistressInferenceService
from apps.api.tests.test_api_endpoints import (
    FREE_USER_ID,
    PRO_USER_ID,
    TEST_SIGNING_KEY,
    _FakeApiRepository,
)


def _make_client(
    *,
    repo: _FakeApiRepository | None = None,
    public_rpm: int = 60,
    free_rpm: int = 30,
    free_daily_quota: int = 500,
    pro_rpm: int = 120,
    pro_daily_quota: int = 10000,
) -> tuple[TestClient, _FakeApiRepository]:
    active_repo = repo or _FakeApiRepository()
    settings = ApiSettings(
        APP_ENV="ci",
        API_JWT_SECRET=TEST_SIGNING_KEY,
        API_LOAD_MODEL_FROM_S3=False,
        API_PUBLIC_RATE_LIMIT_MAX_REQUESTS=public_rpm,
        API_FREE_KEY_RATE_LIMIT_PER_MIN=free_rpm,
        API_FREE_KEY_DAILY_QUOTA=free_daily_quota,
        API_PRO_KEY_RATE_LIMIT_PER_MIN=pro_rpm,
        API_PRO_KEY_DAILY_QUOTA=pro_daily_quota,
    )
    app = create_app(
        settings=settings,
        repo=active_repo,
        inference=DistressInferenceService(settings),
        load_model_on_startup=False,
    )
    return TestClient(app), active_repo


def _jwt_headers(user_id: str, email: str) -> dict[str, str]:
    tok = create_access_token(user_id=user_id, email=email, secret=TEST_SIGNING_KEY)
    return {"Authorization": f"Bearer {tok}"}


def test_developer_api_key_generation_policy_and_sliding_limiter() -> None:
    """Verify key entropy/hashing, route-to-scope mapping, and bounded sliding window."""
    key_a, prefix_a, hash_a = generate_developer_api_key()
    key_b, prefix_b, hash_b = generate_developer_api_key()

    assert key_a != key_b
    assert prefix_a != prefix_b
    assert hash_a != hash_b
    assert key_a.startswith(f"{prefix_a}_")
    assert len(hash_a) == 64
    assert hash_developer_api_key(key_a) == hash_a
    assert is_developer_api_key(key_a) is True
    assert is_developer_api_key("not-an-arthala-key") is False

    # Route policy resolution
    expected_policies = [
        ("GET", "/v1/screener", "screener:read"),
        ("GET", "/v1/tickers/BBCA", "tickers:read"),
        ("GET", "/v1/dividends/calendar", "dividends:read"),
        ("POST", "/v1/predict/distress", "predict:write"),
        ("GET", "/v1/watchlist", "watchlist:read"),
        ("POST", "/v1/watchlist", "watchlist:write"),
        ("DELETE", "/v1/watchlist/BBCA", "watchlist:write"),
    ]
    for method, path, expected_scope in expected_policies:
        policy = resolve_endpoint_policy(method, path)
        assert policy is not None
        assert policy.required_scope == expected_scope
    assert resolve_endpoint_policy("OPTIONS", "/v1/screener") is None
    assert resolve_endpoint_policy("GET", "/health") is None
    assert resolve_endpoint_policy("GET", "/metrics") is None
    assert resolve_endpoint_policy("GET", "/v1/developer/keys") is None

    # Sliding window limiter: enforce limit, recover after window, evict bounded buckets
    limiter = TieredSlidingWindowRateLimiter(max_keys=64)
    d1 = limiter.check_and_record(
        "k1", limit=2, window_seconds=60, now_monotonic=100.0, now_epoch=1000.0
    )
    d2 = limiter.check_and_record(
        "k1", limit=2, window_seconds=60, now_monotonic=110.0, now_epoch=1010.0
    )
    d3 = limiter.check_and_record(
        "k1", limit=2, window_seconds=60, now_monotonic=120.0, now_epoch=1020.0
    )
    assert d1.allowed is True and d1.remaining == 1
    assert d2.allowed is True and d2.remaining == 0
    assert d3.allowed is False and d3.retry_after_seconds == 40

    # After oldest hit expires (> 160.0), traffic resumes
    d4 = limiter.check_and_record(
        "k1", limit=2, window_seconds=60, now_monotonic=161.0, now_epoch=1061.0
    )
    assert d4.allowed is True and d4.remaining == 0

    # Bounded eviction keeps internal dict <= max_keys
    for i in range(90):
        limiter.check_and_record(
            f"bucket-{i}",
            limit=5,
            window_seconds=60,
            now_monotonic=200.0 + i,
            now_epoch=2000.0 + i,
        )
    assert len(limiter._buckets) <= 64


def test_free_vs_pro_key_issuance_scope_enforcement_and_revocation() -> None:
    """Verify FREE sandbox limits, PRO scope unlocking, scope 403s, anti-escalation, and revoke."""
    client, _ = _make_client()
    free_hdrs = _jwt_headers(FREE_USER_ID, "free@arthala.id")
    pro_hdrs = _jwt_headers(PRO_USER_ID, "pro@arthala.id")

    with client:
        # 1. Unauthenticated access to /v1/developer/* -> 401
        assert client.get("/v1/developer/keys").status_code == 401
        assert client.get("/v1/developer/usage").status_code == 401

        # 2. FREE user blocked from requesting PRO-only scope predict:write
        forbidden_scope = client.post(
            "/v1/developer/keys",
            headers=free_hdrs,
            json={"name": "Inference Bot", "scopes": ["screener:read", "predict:write"]},
        )
        assert forbidden_scope.status_code == 403
        assert "predict:write" in forbidden_scope.json()["detail"]

        # 3. FREE user creates 1 scoped read-only key
        created = client.post(
            "/v1/developer/keys",
            headers=free_hdrs,
            json={"name": "Screener Script", "scopes": ["screener:read"], "expires_in_days": 30},
        )
        assert created.status_code == 201
        created_body = created.json()
        free_secret = created_body["api_key"]
        free_key_id = created_body["key"]["id"]
        assert free_secret.startswith("arth_live_")
        assert created_body["key"]["scopes"] == ["screener:read"]
        assert created_body["key"]["rate_limit_per_min"] == 30
        assert created_body["key"]["daily_quota"] == 500
        assert "X-API-Key:" in created_body["curl_example"]

        # 4. Listing keys never exposes plaintext secret or hash
        listed = client.get("/v1/developer/keys", headers=free_hdrs)
        assert listed.status_code == 200
        listed_body = listed.json()
        assert listed_body["tier"]["plan_tier"] == "FREE"
        assert listed_body["tier"]["active_key_count"] == 1
        assert listed_body["tier"]["max_active_keys"] == 1
        assert free_secret not in listed.text

        # 5. FREE user blocked from creating a 2nd active key
        second_key = client.post(
            "/v1/developer/keys",
            headers=free_hdrs,
            json={"name": "Second Key", "scopes": ["tickers:read"]},
        )
        assert second_key.status_code == 403

        # 6. Scoped key works on GET /v1/screener with metering headers, fails 403 on tickers:read
        ok_screener = client.get("/v1/screener", headers={"X-API-Key": free_secret})
        assert ok_screener.status_code == 200
        assert ok_screener.headers["X-RateLimit-Limit"] == "30"
        assert ok_screener.headers["X-Arthala-Daily-Quota"] == "500"
        assert ok_screener.headers["X-Arthala-Daily-Remaining"] == "499"
        assert ok_screener.headers["X-Arthala-Key-Prefix"] == created_body["key"]["key_prefix"]

        missing_scope = client.get("/v1/tickers/BBCA", headers={"X-API-Key": free_secret})
        assert missing_scope.status_code == 403
        assert "tickers:read" in missing_scope.json()["detail"]

        # 7. Anti-escalation: API key cannot manage /v1/developer/keys (X-API-Key OR Bearer)
        anti_hdr = client.get("/v1/developer/keys", headers={"X-API-Key": free_secret})
        assert anti_hdr.status_code == 403
        assert (
            client.get(
                "/v1/developer/keys",
                headers={"Authorization": f"Bearer {free_secret}"},
            ).status_code
            == 403
        )

        # 8. Revoking FREE key immediately rejects subsequent requests with 401
        revoked = client.delete(f"/v1/developer/keys/{free_key_id}", headers=free_hdrs)
        assert revoked.status_code == 200
        assert revoked.json()["revoked"] is True
        assert client.get("/v1/screener", headers={"X-API-Key": free_secret}).status_code == 401
        revoke_again = client.delete(f"/v1/developer/keys/{free_key_id}", headers=free_hdrs)
        assert revoke_again.status_code == 404

        # 9. PRO user issues full-scope key & calls watchlist + predict via Bearer & X-API-Key
        pro_created = client.post(
            "/v1/developer/keys",
            headers=pro_hdrs,
            json={
                "name": "Quant Pipeline",
                "scopes": ["screener:read", "predict:write", "watchlist:read", "watchlist:write"],
                "expires_in_days": 90,
            },
        )
        assert pro_created.status_code == 201
        pro_secret = pro_created.json()["api_key"]
        assert pro_created.json()["key"]["rate_limit_per_min"] == 120
        assert pro_created.json()["key"]["daily_quota"] == 10000

        # Watchlist read via Authorization: Bearer arth_live_...
        wl_get = client.get("/v1/watchlist", headers={"Authorization": f"Bearer {pro_secret}"})
        assert wl_get.status_code == 200
        assert wl_get.json()["plan_tier"] == "PRO"

        # Watchlist write via X-API-Key
        wl_post = client.post(
            "/v1/watchlist",
            headers={"X-API-Key": pro_secret},
            json={"ticker": "BBCA"},
        )
        assert wl_post.status_code == 201
        assert wl_post.json()["ticker"] == "BBCA"

        # Live ML inference via X-API-Key with predict:write scope
        pred_resp = client.post(
            "/v1/predict/distress",
            headers={"X-API-Key": pro_secret},
            json={"ticker": "BBCA"},
        )
        assert pred_resp.status_code == 200
        assert pred_resp.json()["ticker"] == "BBCA"


def test_rate_limiting_daily_quota_metering_and_expired_key_guards() -> None:
    """Verify per-minute 429, daily quota 429, public IP 429, usage metering, and expiry."""
    client, repo = _make_client(
        public_rpm=2,
        free_rpm=2,
        free_daily_quota=2,
        pro_rpm=5,
        pro_daily_quota=3,
    )
    free_hdrs = _jwt_headers(FREE_USER_ID, "free@arthala.id")
    pro_hdrs = _jwt_headers(PRO_USER_ID, "pro@arthala.id")

    with client:
        # 1. Public anonymous per-IP sliding-window rate limit (limit=2)
        p1 = client.get("/v1/status")
        p2 = client.get("/v1/status")
        p3 = client.get("/v1/status")
        assert p1.status_code == 200 and p1.headers["X-RateLimit-Remaining"] == "1"
        assert p2.status_code == 200 and p2.headers["X-RateLimit-Remaining"] == "0"
        assert p3.status_code == 429 and int(p3.headers["Retry-After"]) >= 1

        # 2. FREE key per-minute rate limit (limit=2) + usage metering
        free_key = client.post(
            "/v1/developer/keys",
            headers=free_hdrs,
            json={"name": "Throttle Check", "scopes": ["screener:read", "tickers:read"]},
        ).json()["api_key"]

        assert client.get("/v1/screener", headers={"X-API-Key": free_key}).status_code == 200
        assert client.get("/v1/tickers/BBCA", headers={"X-API-Key": free_key}).status_code == 200
        rl_resp = client.get("/v1/screener", headers={"X-API-Key": free_key})
        assert rl_resp.status_code == 429
        assert "per-minute rate limit" in rl_resp.json()["detail"].lower()
        assert int(rl_resp.headers["Retry-After"]) >= 1

        usage = client.get("/v1/developer/usage?days=7", headers=free_hdrs)
        assert usage.status_code == 200
        usage_body = usage.json()
        assert usage_body["requests_today"] == 2
        assert usage_body["daily_remaining"] == 0
        assert usage_body["total_requests_window"] == 2
        assert usage_body["total_rate_limited_window"] == 1
        by_ep = {
            item["endpoint_group"]: item["request_count"] for item in usage_body["by_endpoint"]
        }
        assert by_ep == {"screener": 1, "tickers": 1}

        # 3. PRO key hits daily quota (daily_quota=3 while rpm=5)
        pro_created = client.post(
            "/v1/developer/keys",
            headers=pro_hdrs,
            json={"name": "Daily Cap Key", "scopes": ["screener:read"]},
        ).json()
        pro_key = pro_created["api_key"]
        pro_key_id = pro_created["key"]["id"]

        for expected_rem in ("2", "1", "0"):
            r = client.get("/v1/screener", headers={"X-API-Key": pro_key})
            assert r.status_code == 200
            assert r.headers["X-Arthala-Daily-Remaining"] == expected_rem

        daily_blocked = client.get("/v1/screener", headers={"X-API-Key": pro_key})
        assert daily_blocked.status_code == 429
        assert "daily quota exceeded" in daily_blocked.json()["detail"].lower()
        assert daily_blocked.headers["X-Arthala-Daily-Remaining"] == "0"

        # 4. Expired key is rejected with 401
        repo.api_keys[pro_key_id]["expires_at"] = datetime.now(tz=UTC) - timedelta(minutes=1)
        expired_resp = client.get("/v1/screener", headers={"X-API-Key": pro_key})
        assert expired_resp.status_code == 401
        assert "expired" in expired_resp.json()["detail"].lower()

        # 5. Malformed / unknown key rejected with 401
        assert client.get("/v1/screener", headers={"X-API-Key": "bad"}).status_code == 401
        assert (
            client.get(
                "/v1/screener",
                headers={"X-API-Key": "arth_live_00000000_000000000000000000000000"},
            ).status_code
            == 401
        )
