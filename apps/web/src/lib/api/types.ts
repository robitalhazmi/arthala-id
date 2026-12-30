/**
 * TypeScript API contracts mirroring `apps/api/app/schemas/api.py` (Pydantic v2).
 */

export type RiskTier = "SAFE" | "WATCH" | "HIGH_RISK";

export type DividendSafetyTier = "SAFE" | "WATCH" | "AT_RISK";

export type RiskProfile = "CONSERVATIVE" | "BALANCED" | "INCOME" | "GROWTH";

export type ConcentrationTier = "EMPTY" | "WELL_DIVERSIFIED" | "MODERATE" | "HIGH";

export type RecommendationSource = "watchlist" | "custom_tickers" | "cold_start";

export type PlanTier = "FREE" | "PRO";

export type SortDirection = "asc" | "desc";

export type ScreenerSortKey =
  | "ticker"
  | "close_price"
  | "daily_change_pct"
  | "volume"
  | "market_cap_idr"
  | "per_ttm"
  | "pbv"
  | "roe_pct"
  | "der"
  | "rev_growth_yoy_pct"
  | "net_inc_growth_yoy_pct"
  | "dividend_yield_pct"
  | "altman_z_score"
  | "beneish_m_score"
  | "distress_prob";

export interface ShapDriverExplanation {
  feature: string;
  label: string;
  feature_value: number | null;
  formatted_value: string;
  shap_value: number;
  direction: "increases_risk" | "reduces_risk";
  impact_magnitude: "high" | "medium" | "low";
  reason: string;
}

export interface HealthResponse {
  status: "ok" | "degraded";
  service: string;
  product: string;
  author: string;
  version: string;
  database: "ok" | "unavailable";
  ml_model_loaded: boolean;
  active_model_version: string;
  model_source: string;
  timestamp_utc: string;
}

export interface ScreenerQueryParams {
  q?: string;
  sector?: string;
  risk_tier?: RiskTier;
  min_per?: number;
  max_per?: number;
  min_pbv?: number;
  max_pbv?: number;
  min_roe?: number;
  max_der?: number;
  min_dividend_yield?: number;
  only_fca?: boolean;
  sort_by?: ScreenerSortKey;
  sort_dir?: SortDirection;
  page?: number;
  page_size?: number;
}

export interface ScreenerItem {
  ticker: string;
  company_name: string;
  sector: string | null;
  sub_sector: string | null;
  listing_board: string | null;
  special_notations: string[];
  as_of_date: string;
  close_price: number | null;
  daily_change_pct: number | null;
  volume: number | null;
  market_cap_idr: number | null;
  ttm_eps: number | null;
  per_ttm: number | null;
  pbv: number | null;
  roe_pct: number | null;
  der: number | null;
  rev_growth_yoy_pct: number | null;
  net_inc_growth_yoy_pct: number | null;
  dividend_yield_pct: number | null;
  altman_z_score: number | null;
  beneish_m_score: number | null;
  distress_prob: number | null;
  risk_tier: RiskTier | null;
  model_version: string;
}

export interface ScreenerResponse {
  items: ScreenerItem[];
  total: number;
  page: number;
  page_size: number;
  total_pages: number;
  sectors: string[];
  as_of_date: string | null;
  model_version: string | null;
}

export interface TickerProfile {
  ticker: string;
  company_name: string;
  sector: string | null;
  sub_sector: string | null;
  listing_board: string | null;
  special_notations: string[];
  is_active: boolean;
  is_banking_sector: boolean;
}

export interface TickerLatestMetrics {
  as_of_date: string | null;
  close_price: number | null;
  daily_change_pct: number | null;
  volume: number | null;
  market_cap_idr: number | null;
  ttm_eps: number | null;
  per_ttm: number | null;
  pbv: number | null;
  roe_pct: number | null;
  der: number | null;
  rev_growth_yoy_pct: number | null;
  net_inc_growth_yoy_pct: number | null;
  dividend_yield_pct: number | null;
  altman_z_score: number | null;
  beneish_m_score: number | null;
  distress_prob: number | null;
  risk_tier: RiskTier | null;
  model_version: string | null;
  updated_at: string | null;
}

export interface OhlcvPoint {
  trade_date: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  daily_change_pct: number;
}

export interface QuarterlyFinancialItem {
  fiscal_year: number;
  fiscal_quarter: number;
  revenue_idr: number | null;
  net_income_idr: number | null;
  operating_cf_idr: number | null;
  total_assets_idr: number | null;
  total_liabilities_idr: number | null;
  total_equity_idr: number | null;
  short_term_debt_idr: number | null;
  eps: number | null;
  filing_date: string | null;
}

export interface DividendItem {
  id: number;
  fiscal_year: number | null;
  dividend_per_share: number;
  currency: string;
  cum_date: string;
  ex_date: string | null;
  recording_date: string | null;
  payment_date: string | null;
  payout_ratio_pct: number | null;
  dividend_safety_tier: DividendSafetyTier | null;
  dividend_cut_prob?: number | null;
}

export interface TickerDetailResponse {
  profile: TickerProfile;
  latest: TickerLatestMetrics | null;
  shap_top3_en: ShapDriverExplanation[];
  shap_top3_id: ShapDriverExplanation[];
  price_series: OhlcvPoint[];
  quarterly_financials: QuarterlyFinancialItem[];
  dividends: DividendItem[];
}

export interface DistressFeatureInput {
  is_banking_sector?: boolean;
  annualized_eps?: number | null;
  per_ttm?: number | null;
  pbv?: number | null;
  roe_pct?: number | null;
  der?: number | null;
  leverage_assets_ratio?: number | null;
  equity_to_assets_ratio?: number | null;
  rev_growth_yoy_pct?: number | null;
  net_inc_growth_yoy_pct?: number | null;
  dividend_yield_pct?: number | null;
  dividend_streak_3y?: number | null;
  accruals_ratio?: number | null;
  altman_z_score?: number | null;
  beneish_m_score?: number | null;
  short_term_debt_pressure?: number | null;
  altman_z_sector_pct?: number | null;
  roe_sector_pct?: number | null;
  der_sector_pct?: number | null;
  accruals_sector_pct?: number | null;
  beneish_m_sector_pct?: number | null;
}

export interface PredictDistressRequest {
  ticker?: string;
  features?: DistressFeatureInput;
  top_k?: number;
}

export interface PredictDistressResponse {
  ticker: string | null;
  distress_prob: number;
  risk_tier: RiskTier;
  base_value: number;
  shap_top3_en: ShapDriverExplanation[];
  shap_top3_id: ShapDriverExplanation[];
  model_version: string;
  model_source: string;
  inference_ms: number;
  banking_sector_adjusted: boolean;
}

export interface AuthRegisterRequest {
  email: string;
  password: string;
  full_name?: string | null;
  preferred_lang?: "en" | "id";
}

export interface AuthLoginRequest {
  email: string;
  password: string;
}

export interface AuthUserProfile {
  id: string;
  email: string;
  full_name: string | null;
  preferred_lang: "en" | "id";
  plan_tier: PlanTier;
  is_pro_active: boolean;
  pro_expires_at: string | null;
  telegram_connected: boolean;
}

export interface AuthTokenResponse {
  access_token: string;
  token_type: "bearer";
  expires_in_seconds: number;
  user: AuthUserProfile;
}

export interface WatchlistUpsertRequest {
  ticker: string;
  alert_on_disclosure?: boolean;
  alert_on_anomaly?: boolean;
  alert_on_dividend?: boolean;
  alert_on_risk_shift?: boolean;
}

export interface WatchlistItem {
  ticker: string;
  company_name: string;
  sector: string | null;
  alert_on_disclosure: boolean;
  alert_on_anomaly: boolean;
  alert_on_dividend: boolean;
  alert_on_risk_shift: boolean;
  created_at: string | null;
  as_of_date: string | null;
  close_price: number | null;
  daily_change_pct: number | null;
  dividend_yield_pct: number | null;
  distress_prob: number | null;
  risk_tier: RiskTier | null;
}

export interface WatchlistResponse {
  plan_tier: PlanTier;
  is_pro_active: boolean;
  pro_expires_at: string | null;
  watchlist_limit: number | null;
  telegram_connected: boolean;
  items: WatchlistItem[];
}

export interface WatchlistDeleteResponse {
  deleted: boolean;
  ticker: string;
}

export interface TelegramLinkResponse {
  bot_username: string;
  token: string;
  deep_link_url: string;
  expires_in_seconds: number;
}

export interface DividendCalendarQueryParams {
  from_date?: string;
  to_date?: string;
  ticker?: string;
  upcoming_only?: boolean;
  page?: number;
  page_size?: number;
}

export interface DividendCalendarItem {
  id: number;
  ticker: string;
  company_name: string;
  sector: string | null;
  fiscal_year: number | null;
  dividend_per_share: number;
  currency: string;
  cum_date: string;
  ex_date: string | null;
  recording_date: string | null;
  payment_date: string | null;
  payout_ratio_pct: number | null;
  dividend_safety_tier: DividendSafetyTier | null;
  dividend_cut_prob?: number | null;
  close_price: number | null;
  dividend_yield_pct: number | null;
  risk_tier: RiskTier | null;
}

export interface DividendCalendarResponse {
  items: DividendCalendarItem[];
  total: number;
  page: number;
  page_size: number;
  total_pages: number;
}

export interface PipelineRunStatusItem {
  run_id: string;
  pipeline_name: string;
  status: string;
  rows_processed: number;
  rows_quarantined: number;
  watermark_value: string | null;
  drift_detected: boolean;
  started_at: string | null;
  finished_at: string | null;
}

export interface SystemStatusResponse {
  overall_status: "healthy" | "degraded";
  product: string;
  author: string;
  checked_at_utc: string;
  database_ok: boolean;
  tickers_tracked: number;
  latest_screener_as_of: string | null;
  active_model_version: string;
  model_source: string;
  drift_detected: boolean;
  last_drift_check_at: string | null;
  total_rows_quarantined_recent: number;
  pipelines: PipelineRunStatusItem[];
}

export interface SectorExposureItem {
  sector: string;
  count: number;
  weight_pct: number;
  tickers: string[];
}

export interface PortfolioRiskProfile {
  watched_count: number;
  sector_count: number;
  hhi_index: number;
  diversification_score: number;
  concentration_tier: ConcentrationTier;
  dominant_sector: string | null;
  dominant_sector_weight_pct: number;
  avg_distress_prob: number | null;
  avg_dividend_yield_pct: number | null;
  avg_roe_pct: number | null;
  avg_per_ttm: number | null;
  avg_pbv: number | null;
  risk_tier_counts: Record<string, number>;
  sector_breakdown: SectorExposureItem[];
  summary_en: string;
  summary_id: string;
}

export interface RecommendedCandidateItem {
  ticker: string;
  company_name: string;
  sector: string | null;
  sub_sector: string | null;
  close_price: number | null;
  daily_change_pct: number | null;
  per_ttm: number | null;
  pbv: number | null;
  roe_pct: number | null;
  dividend_yield_pct: number | null;
  altman_z_score: number | null;
  distress_prob: number | null;
  risk_tier: RiskTier | null;
  dividend_safety_tier: DividendSafetyTier | null;
  dividend_cut_prob: number | null;
  match_score: number;
  cosine_similarity: number;
  diversification_gain: number;
  projected_hhi: number;
  projected_hhi_delta: number;
  diversifies_sector: boolean;
  reasons_en: string[];
  reasons_id: string[];
}

export interface PortfolioRecommendationsResponse {
  risk_profile: RiskProfile;
  source: RecommendationSource;
  analyzed_tickers: string[];
  universe_size: number;
  portfolio_profile: PortfolioRiskProfile;
  recommendations: RecommendedCandidateItem[];
  generated_at_utc: string;
}

export type DeveloperApiScope =
  | "screener:read"
  | "tickers:read"
  | "dividends:read"
  | "predict:write"
  | "watchlist:read"
  | "watchlist:write";

export interface DeveloperTierLimits {
  plan_tier: PlanTier;
  is_pro_active: boolean;
  max_active_keys: number;
  active_key_count: number;
  rate_limit_per_min: number;
  daily_quota: number;
  allowed_scopes: DeveloperApiScope[];
  pro_only_scopes: DeveloperApiScope[];
}

export interface DeveloperApiKeyCreateRequest {
  name: string;
  scopes: DeveloperApiScope[];
  expires_in_days?: number | null;
}

export interface DeveloperApiKeyItem {
  id: string;
  name: string;
  key_prefix: string;
  scopes: DeveloperApiScope[];
  rate_limit_per_min: number;
  daily_quota: number;
  is_active: boolean;
  requests_today: number;
  total_requests: number;
  last_used_at: string | null;
  expires_at: string | null;
  revoked_at: string | null;
  created_at: string;
}

export interface DeveloperApiKeyCreateResponse {
  key: DeveloperApiKeyItem;
  api_key: string;
  curl_example: string;
}

export interface DeveloperApiKeyListResponse {
  tier: DeveloperTierLimits;
  keys: DeveloperApiKeyItem[];
}

export interface DeveloperApiKeyRevokeResponse {
  revoked: boolean;
  key_id: string;
}

export interface DeveloperUsageDailyPoint {
  usage_date: string;
  request_count: number;
  error_count: number;
  rate_limited_count: number;
  avg_latency_ms: number;
}

export interface DeveloperUsageEndpointItem {
  endpoint_group: string;
  request_count: number;
  error_count: number;
  rate_limited_count: number;
  avg_latency_ms: number;
}

export interface DeveloperUsageResponse {
  days: number;
  plan_tier: PlanTier;
  is_pro_active: boolean;
  rate_limit_per_min: number;
  daily_quota: number;
  requests_today: number;
  daily_remaining: number;
  total_requests_window: number;
  total_errors_window: number;
  total_rate_limited_window: number;
  avg_latency_ms: number;
  daily: DeveloperUsageDailyPoint[];
  by_endpoint: DeveloperUsageEndpointItem[];
  generated_at_utc: string;
}
