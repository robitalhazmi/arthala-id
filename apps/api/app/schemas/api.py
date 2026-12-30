"""Pydantic v2 contracts for all Arthala ID v1 REST API endpoints."""

from __future__ import annotations

import re
from datetime import date, datetime
from typing import Literal

from pydantic import BaseModel, Field, field_validator, model_validator

from apps.api.app.ml.shap_mapper import ShapDriverExplanation

RiskTier = Literal["SAFE", "WATCH", "HIGH_RISK"]
DividendSafetyTier = Literal["SAFE", "WATCH", "AT_RISK"]
RiskProfile = Literal["CONSERVATIVE", "BALANCED", "INCOME", "GROWTH"]
ConcentrationTier = Literal["EMPTY", "WELL_DIVERSIFIED", "MODERATE", "HIGH"]
RecommendationSource = Literal["watchlist", "custom_tickers", "cold_start"]
_EMAIL_PATTERN = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class HealthResponse(BaseModel):
    """Response payload for ``GET /health``."""

    status: Literal["ok", "degraded"]
    service: str = "arthala-api"
    product: str = "Arthala ID"
    author: str = "Robit Al Hazmi"
    version: str
    database: Literal["ok", "unavailable"]
    ml_model_loaded: bool
    active_model_version: str
    model_source: str
    timestamp_utc: datetime


class ScreenerItem(BaseModel):
    """Single IDX stock row returned by ``GET /v1/screener``."""

    ticker: str
    company_name: str
    sector: str | None = None
    sub_sector: str | None = None
    listing_board: str | None = None
    special_notations: list[str] = Field(default_factory=list)
    as_of_date: date
    close_price: float | None = None
    daily_change_pct: float | None = None
    volume: int | None = None
    market_cap_idr: float | None = None
    ttm_eps: float | None = None
    per_ttm: float | None = None
    pbv: float | None = None
    roe_pct: float | None = None
    der: float | None = None
    rev_growth_yoy_pct: float | None = None
    net_inc_growth_yoy_pct: float | None = None
    dividend_yield_pct: float | None = None
    altman_z_score: float | None = None
    beneish_m_score: float | None = None
    distress_prob: float | None = None
    risk_tier: RiskTier | None = None
    model_version: str


class ScreenerResponse(BaseModel):
    """Paginated response payload for ``GET /v1/screener``."""

    items: list[ScreenerItem]
    total: int
    page: int
    page_size: int
    total_pages: int
    sectors: list[str] = Field(default_factory=list)
    as_of_date: date | None = None
    model_version: str | None = None


class TickerProfile(BaseModel):
    """Core issuer metadata from ``dim_tickers``."""

    ticker: str
    company_name: str
    sector: str | None = None
    sub_sector: str | None = None
    listing_board: str | None = None
    special_notations: list[str] = Field(default_factory=list)
    is_active: bool = True
    is_banking_sector: bool = False


class TickerLatestMetrics(BaseModel):
    """Latest valuation, forensic ratios, and ML distress score for a single ticker."""

    as_of_date: date | None = None
    close_price: float | None = None
    daily_change_pct: float | None = None
    volume: int | None = None
    market_cap_idr: float | None = None
    ttm_eps: float | None = None
    per_ttm: float | None = None
    pbv: float | None = None
    roe_pct: float | None = None
    der: float | None = None
    rev_growth_yoy_pct: float | None = None
    net_inc_growth_yoy_pct: float | None = None
    dividend_yield_pct: float | None = None
    altman_z_score: float | None = None
    beneish_m_score: float | None = None
    distress_prob: float | None = None
    risk_tier: RiskTier | None = None
    model_version: str | None = None
    updated_at: datetime | None = None


class OhlcvPoint(BaseModel):
    """Single OHLCV candlestick bar for TradingView Lightweight Charts."""

    trade_date: date
    open: float
    high: float
    low: float
    close: float
    volume: int
    daily_change_pct: float = 0.0


class QuarterlyFinancialItem(BaseModel):
    """Single quarterly financial statement record from ``fct_quarterly_financials``."""

    fiscal_year: int
    fiscal_quarter: int
    revenue_idr: float | None = None
    net_income_idr: float | None = None
    operating_cf_idr: float | None = None
    total_assets_idr: float | None = None
    total_liabilities_idr: float | None = None
    total_equity_idr: float | None = None
    short_term_debt_idr: float | None = None
    eps: float | None = None
    filing_date: date | None = None


class DividendItem(BaseModel):
    """Dividend record for ticker deep-dive."""

    id: int
    fiscal_year: int | None = None
    dividend_per_share: float
    currency: str = "IDR"
    cum_date: date
    ex_date: date | None = None
    recording_date: date | None = None
    payment_date: date | None = None
    payout_ratio_pct: float | None = None
    dividend_safety_tier: DividendSafetyTier | None = None
    dividend_cut_prob: float | None = Field(default=None, ge=0.0, le=1.0)


class TickerDetailResponse(BaseModel):
    """Full response payload for ``GET /v1/tickers/{symbol}``."""

    profile: TickerProfile
    latest: TickerLatestMetrics | None = None
    shap_top3_en: list[ShapDriverExplanation] = Field(default_factory=list)
    shap_top3_id: list[ShapDriverExplanation] = Field(default_factory=list)
    price_series: list[OhlcvPoint] = Field(default_factory=list)
    quarterly_financials: list[QuarterlyFinancialItem] = Field(default_factory=list)
    dividends: list[DividendItem] = Field(default_factory=list)


class DistressFeatureInput(BaseModel):
    """Optional leak-free forensic & fundamental features for ``POST /v1/predict/distress``."""

    is_banking_sector: bool = False
    annualized_eps: float | None = None
    per_ttm: float | None = None
    pbv: float | None = None
    roe_pct: float | None = None
    der: float | None = None
    leverage_assets_ratio: float | None = None
    equity_to_assets_ratio: float | None = None
    rev_growth_yoy_pct: float | None = None
    net_inc_growth_yoy_pct: float | None = None
    dividend_yield_pct: float | None = None
    dividend_streak_3y: int | None = Field(default=None, ge=0, le=10)
    accruals_ratio: float | None = None
    altman_z_score: float | None = None
    beneish_m_score: float | None = None
    short_term_debt_pressure: float | None = None
    altman_z_sector_pct: float | None = Field(default=None, ge=0.0, le=100.0)
    roe_sector_pct: float | None = Field(default=None, ge=0.0, le=100.0)
    der_sector_pct: float | None = Field(default=None, ge=0.0, le=100.0)
    accruals_sector_pct: float | None = Field(default=None, ge=0.0, le=100.0)
    beneish_m_sector_pct: float | None = Field(default=None, ge=0.0, le=100.0)


class PredictDistressRequest(BaseModel):
    """Request payload for live ``POST /v1/predict/distress`` inference."""

    ticker: str | None = Field(default=None, max_length=12)
    features: DistressFeatureInput | None = None
    top_k: int = Field(default=3, ge=1, le=5)

    @model_validator(mode="after")
    def _require_ticker_or_features(self) -> PredictDistressRequest:
        has_ticker = bool(self.ticker and self.ticker.strip())
        if not has_ticker and self.features is None:
            raise ValueError("Provide either 'ticker' or 'features' for distress inference")
        return self


class PredictDistressResponse(BaseModel):
    """Live LightGBM + bilingual SHAP prediction payload."""

    ticker: str | None = None
    distress_prob: float = Field(ge=0.0, le=1.0)
    risk_tier: RiskTier
    base_value: float
    shap_top3_en: list[ShapDriverExplanation]
    shap_top3_id: list[ShapDriverExplanation]
    model_version: str
    model_source: str
    inference_ms: float
    banking_sector_adjusted: bool


class AuthRegisterRequest(BaseModel):
    """Request payload for ``POST /v1/auth/register`` (always creates ``FREE`` tier)."""

    email: str = Field(min_length=5, max_length=254)
    password: str = Field(min_length=8, max_length=128)
    full_name: str | None = Field(default=None, max_length=120)
    preferred_lang: Literal["en", "id"] = "en"

    @field_validator("email")
    @classmethod
    def _validate_email(cls, value: str) -> str:
        normalized = value.strip().lower()
        if not _EMAIL_PATTERN.match(normalized):
            raise ValueError("Please provide a valid email address")
        return normalized


class AuthLoginRequest(BaseModel):
    """Request payload for ``POST /v1/auth/login``."""

    email: str = Field(min_length=5, max_length=254)
    password: str = Field(min_length=1, max_length=128)

    @field_validator("email")
    @classmethod
    def _validate_email(cls, value: str) -> str:
        normalized = value.strip().lower()
        if not _EMAIL_PATTERN.match(normalized):
            raise ValueError("Please provide a valid email address")
        return normalized


class AuthUserProfile(BaseModel):
    """Authenticated investor profile returned by ``/v1/auth/*``."""

    id: str
    email: str
    full_name: str | None = None
    preferred_lang: Literal["en", "id"] = "en"
    plan_tier: Literal["FREE", "PRO"] = "FREE"
    is_pro_active: bool = False
    pro_expires_at: datetime | None = None
    telegram_connected: bool = False


class AuthTokenResponse(BaseModel):
    """Issued HS256 Bearer JWT & investor profile from register/login."""

    access_token: str
    token_type: Literal["bearer"] = "bearer"  # noqa: S105
    expires_in_seconds: int
    user: AuthUserProfile


class WatchlistUpsertRequest(BaseModel):
    """Request payload for ``POST /v1/watchlist``."""

    ticker: str = Field(min_length=2, max_length=12)
    alert_on_disclosure: bool = True
    alert_on_anomaly: bool = True
    alert_on_dividend: bool = True
    alert_on_risk_shift: bool = True


class WatchlistItem(BaseModel):
    """Single watched ticker with alert preferences and latest snapshot metrics."""

    ticker: str
    company_name: str
    sector: str | None = None
    alert_on_disclosure: bool
    alert_on_anomaly: bool
    alert_on_dividend: bool
    alert_on_risk_shift: bool
    created_at: datetime | None = None
    as_of_date: date | None = None
    close_price: float | None = None
    daily_change_pct: float | None = None
    dividend_yield_pct: float | None = None
    distress_prob: float | None = None
    risk_tier: RiskTier | None = None


class WatchlistResponse(BaseModel):
    """Response payload for ``GET /v1/watchlist``."""

    plan_tier: Literal["FREE", "PRO"]
    is_pro_active: bool
    pro_expires_at: datetime | None = None
    watchlist_limit: int | None = None
    telegram_connected: bool
    items: list[WatchlistItem]


class WatchlistDeleteResponse(BaseModel):
    """Response payload for ``DELETE /v1/watchlist/{symbol}``."""

    deleted: bool
    ticker: str


class TelegramLinkResponse(BaseModel):
    """Response payload for ``POST /v1/watchlist/telegram-link``."""

    bot_username: str
    token: str
    deep_link_url: str
    expires_in_seconds: int


class DividendCalendarItem(BaseModel):
    """Single dividend event row returned by ``GET /v1/dividends/calendar``."""

    id: int
    ticker: str
    company_name: str
    sector: str | None = None
    fiscal_year: int | None = None
    dividend_per_share: float
    currency: str = "IDR"
    cum_date: date
    ex_date: date | None = None
    recording_date: date | None = None
    payment_date: date | None = None
    payout_ratio_pct: float | None = None
    dividend_safety_tier: DividendSafetyTier | None = None
    dividend_cut_prob: float | None = Field(default=None, ge=0.0, le=1.0)
    close_price: float | None = None
    dividend_yield_pct: float | None = None
    risk_tier: RiskTier | None = None


class DividendCalendarResponse(BaseModel):
    """Paginated response payload for ``GET /v1/dividends/calendar``."""

    items: list[DividendCalendarItem]
    total: int
    page: int
    page_size: int
    total_pages: int


class PipelineRunStatusItem(BaseModel):
    """Latest run telemetry per pipeline name from ``pipeline_runs``."""

    run_id: str
    pipeline_name: str
    status: str
    rows_processed: int = 0
    rows_quarantined: int = 0
    watermark_value: str | None = None
    drift_detected: bool = False
    started_at: datetime | None = None
    finished_at: datetime | None = None


class SystemStatusResponse(BaseModel):
    """Public live data & MLOps health response for ``GET /v1/status``."""

    overall_status: Literal["healthy", "degraded"]
    product: str = "Arthala ID"
    author: str = "Robit Al Hazmi"
    checked_at_utc: datetime
    database_ok: bool
    tickers_tracked: int
    latest_screener_as_of: date | None = None
    active_model_version: str
    model_source: str
    drift_detected: bool
    last_drift_check_at: datetime | None = None
    total_rows_quarantined_recent: int
    pipelines: list[PipelineRunStatusItem]


class SectorExposureItem(BaseModel):
    """Single IDX sector exposure slice inside a user's watchlist portfolio."""

    sector: str
    count: int = Field(ge=1)
    weight_pct: float = Field(ge=0.0, le=100.0)
    tickers: list[str]


class PortfolioRiskProfile(BaseModel):
    """Watchlist sector concentration (HHI) and risk profile diagnostics (Task 6.3)."""

    watched_count: int = Field(ge=0)
    sector_count: int = Field(ge=0)
    hhi_index: float = Field(ge=0.0, le=1.0)
    diversification_score: float = Field(ge=0.0, le=100.0)
    concentration_tier: ConcentrationTier
    dominant_sector: str | None = None
    dominant_sector_weight_pct: float = Field(default=0.0, ge=0.0, le=100.0)
    avg_distress_prob: float | None = Field(default=None, ge=0.0, le=1.0)
    avg_dividend_yield_pct: float | None = None
    avg_roe_pct: float | None = None
    avg_per_ttm: float | None = None
    avg_pbv: float | None = None
    risk_tier_counts: dict[str, int] = Field(
        default_factory=lambda: {"SAFE": 0, "WATCH": 0, "HIGH_RISK": 0}
    )
    sector_breakdown: list[SectorExposureItem] = Field(default_factory=list)
    summary_en: str
    summary_id: str


class RecommendedCandidateItem(BaseModel):
    """Single diversifying IDX dividend/value candidate scored via cosine similarity."""

    ticker: str
    company_name: str
    sector: str | None = None
    sub_sector: str | None = None
    close_price: float | None = None
    daily_change_pct: float | None = None
    per_ttm: float | None = None
    pbv: float | None = None
    roe_pct: float | None = None
    dividend_yield_pct: float | None = None
    altman_z_score: float | None = None
    distress_prob: float | None = Field(default=None, ge=0.0, le=1.0)
    risk_tier: RiskTier | None = None
    dividend_safety_tier: DividendSafetyTier | None = None
    dividend_cut_prob: float | None = Field(default=None, ge=0.0, le=1.0)
    match_score: float = Field(ge=0.0, le=100.0)
    cosine_similarity: float = Field(ge=0.0, le=1.0)
    diversification_gain: float = Field(ge=0.0, le=1.0)
    projected_hhi: float = Field(ge=0.0, le=1.0)
    projected_hhi_delta: float
    diversifies_sector: bool
    reasons_en: list[str]
    reasons_id: list[str]


class PortfolioRecommendationsResponse(BaseModel):
    """Response payload for v2 Personalized Portfolio Risk Recommender (Task 6.3)."""

    risk_profile: RiskProfile
    source: RecommendationSource
    analyzed_tickers: list[str]
    universe_size: int = Field(ge=0)
    portfolio_profile: PortfolioRiskProfile
    recommendations: list[RecommendedCandidateItem]
    generated_at_utc: datetime


# ---------------------------------------------------------------------------
# v2 Pro Developer API Tier: Scoped API Keys & Usage Metering (Task 6.4)
# ---------------------------------------------------------------------------

DeveloperApiScope = Literal[
    "screener:read",
    "tickers:read",
    "dividends:read",
    "predict:write",
    "watchlist:read",
    "watchlist:write",
]


class DeveloperTierLimits(BaseModel):
    """Active Developer API tier quotas and scope entitlements."""

    plan_tier: Literal["FREE", "PRO"]
    is_pro_active: bool
    max_active_keys: int = Field(ge=1)
    active_key_count: int = Field(ge=0)
    rate_limit_per_min: int = Field(ge=1)
    daily_quota: int = Field(ge=1)
    allowed_scopes: list[DeveloperApiScope]
    pro_only_scopes: list[DeveloperApiScope]


class DeveloperApiKeyCreateRequest(BaseModel):
    """Payload to issue a scoped Developer API key."""

    name: str = Field(min_length=2, max_length=80)
    scopes: list[DeveloperApiScope] = Field(min_length=1, max_length=6)
    expires_in_days: int | None = Field(default=90, ge=1, le=365)

    @field_validator("name")
    @classmethod
    def _strip_name(cls, value: str) -> str:
        cleaned = value.strip()
        if len(cleaned) < 2:
            raise ValueError("API key name must be at least 2 characters")
        return cleaned


class DeveloperApiKeyItem(BaseModel):
    """Safe metadata for an issued Developer API key (never exposes secret or hash)."""

    id: str
    name: str
    key_prefix: str
    scopes: list[DeveloperApiScope]
    rate_limit_per_min: int = Field(ge=1)
    daily_quota: int = Field(ge=1)
    is_active: bool
    requests_today: int = Field(default=0, ge=0)
    total_requests: int = Field(default=0, ge=0)
    last_used_at: datetime | None = None
    expires_at: datetime | None = None
    revoked_at: datetime | None = None
    created_at: datetime


class DeveloperApiKeyCreateResponse(BaseModel):
    """One-time secret reveal payload returned immediately after key issuance."""

    key: DeveloperApiKeyItem
    api_key: str
    curl_example: str


class DeveloperApiKeyListResponse(BaseModel):
    """Developer API keys list paired with active tier entitlements."""

    tier: DeveloperTierLimits
    keys: list[DeveloperApiKeyItem]


class DeveloperApiKeyRevokeResponse(BaseModel):
    """Confirmation payload after revoking a Developer API key."""

    revoked: bool
    key_id: str


class DeveloperUsageDailyPoint(BaseModel):
    """Daily aggregated API usage metrics across a user's Developer API keys."""

    usage_date: date
    request_count: int = Field(ge=0)
    error_count: int = Field(ge=0)
    rate_limited_count: int = Field(ge=0)
    avg_latency_ms: float = Field(ge=0.0)


class DeveloperUsageEndpointItem(BaseModel):
    """Per-endpoint-group usage breakdown for the selected lookback window."""

    endpoint_group: str
    request_count: int = Field(ge=0)
    error_count: int = Field(ge=0)
    rate_limited_count: int = Field(ge=0)
    avg_latency_ms: float = Field(ge=0.0)


class DeveloperUsageResponse(BaseModel):
    """Metered Developer API usage & quota telemetry for the authenticated account."""

    days: int = Field(ge=1, le=90)
    plan_tier: Literal["FREE", "PRO"]
    is_pro_active: bool
    rate_limit_per_min: int = Field(ge=1)
    daily_quota: int = Field(ge=1)
    requests_today: int = Field(ge=0)
    daily_remaining: int = Field(ge=0)
    total_requests_window: int = Field(ge=0)
    total_errors_window: int = Field(ge=0)
    total_rate_limited_window: int = Field(ge=0)
    avg_latency_ms: float = Field(ge=0.0)
    daily: list[DeveloperUsageDailyPoint]
    by_endpoint: list[DeveloperUsageEndpointItem]
    generated_at_utc: datetime
