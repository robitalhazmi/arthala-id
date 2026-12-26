import type {
  AuthTokenResponse,
  AuthUserProfile,
  PlanTier,
  ScreenerItem,
  TickerDetailResponse,
  WatchlistItem,
  WatchlistUpsertRequest,
} from "@/lib/api/types";
import { normalizeTicker } from "@/lib/format";

export const FREE_WATCHLIST_LIMIT = 5;
export const SESSION_STORAGE_KEY = "arthala_web_session";
export const LOCAL_WATCHLIST_STORAGE_KEY = "arthala_local_watchlist";

export interface WebUserSession {
  mode: "local" | "jwt";
  email: string;
  fullName: string;
  planTier: PlanTier;
  accessToken?: string;
  telegramConnected: boolean;
  proExpiresAt: string | null;
}

export function buildMayarCheckoutUrl(
  baseUrl: string | null,
  email?: string | null,
): string | null {
  if (!baseUrl) return null;
  const trimmed = baseUrl.trim();
  if (!trimmed) return null;
  try {
    const url = new URL(trimmed);
    if (email && email.trim()) {
      url.searchParams.set("email", email.trim());
    }
    return url.toString();
  } catch {
    return trimmed;
  }
}

export function createWatchlistItemFromScreener(
  rawTicker: string,
  screenerByTicker?: ReadonlyMap<string, ScreenerItem>,
  prefs?: Partial<Omit<WatchlistUpsertRequest, "ticker">>,
): WatchlistItem | null {
  const ticker = normalizeTicker(rawTicker);
  if (!ticker || ticker.length < 2) return null;
  const matched = screenerByTicker?.get(ticker);

  return {
    ticker,
    company_name: matched?.company_name ?? ticker,
    sector: matched?.sector ?? null,
    alert_on_disclosure: prefs?.alert_on_disclosure ?? true,
    alert_on_anomaly: prefs?.alert_on_anomaly ?? true,
    alert_on_dividend: prefs?.alert_on_dividend ?? true,
    alert_on_risk_shift: prefs?.alert_on_risk_shift ?? true,
    created_at: new Date().toISOString(),
    as_of_date: matched?.as_of_date ?? null,
    close_price: matched?.close_price ?? null,
    daily_change_pct: matched?.daily_change_pct ?? null,
    dividend_yield_pct: matched?.dividend_yield_pct ?? null,
    distress_prob: matched?.distress_prob ?? null,
    risk_tier: matched?.risk_tier ?? null,
  };
}

export function createWatchlistItemFromTickerDetail(
  detail: TickerDetailResponse,
  prefs?: Partial<Omit<WatchlistUpsertRequest, "ticker">>,
): WatchlistItem {
  const { profile, latest } = detail;
  return {
    ticker: normalizeTicker(profile.ticker),
    company_name: profile.company_name,
    sector: profile.sector ?? null,
    alert_on_disclosure: prefs?.alert_on_disclosure ?? true,
    alert_on_anomaly: prefs?.alert_on_anomaly ?? true,
    alert_on_dividend: prefs?.alert_on_dividend ?? true,
    alert_on_risk_shift: prefs?.alert_on_risk_shift ?? true,
    created_at: new Date().toISOString(),
    as_of_date: latest?.as_of_date ?? null,
    close_price: latest?.close_price ?? null,
    daily_change_pct: latest?.daily_change_pct ?? null,
    dividend_yield_pct: latest?.dividend_yield_pct ?? null,
    distress_prob: latest?.distress_prob ?? null,
    risk_tier: latest?.risk_tier ?? null,
  };
}

/**
 * Overlay live `/v1/screener` market & ML fields onto locally stored watchlist items
 * while preserving user alert toggle preferences and creation timestamps.
 */
export function hydrateWatchlistItemsWithScreener(
  items: readonly WatchlistItem[],
  screenerItems: readonly ScreenerItem[],
): WatchlistItem[] {
  if (items.length === 0 || screenerItems.length === 0) {
    return [...items];
  }
  const byTicker = new Map<string, ScreenerItem>();
  for (const row of screenerItems) {
    const norm = normalizeTicker(row.ticker);
    if (norm) {
      byTicker.set(norm, row);
    }
  }
  return items.map((item) => {
    const live = byTicker.get(normalizeTicker(item.ticker));
    if (!live) {
      return item;
    }
    return {
      ...item,
      company_name: live.company_name,
      sector: live.sector ?? item.sector,
      as_of_date: live.as_of_date,
      close_price: live.close_price,
      daily_change_pct: live.daily_change_pct,
      dividend_yield_pct: live.dividend_yield_pct,
      distress_prob: live.distress_prob,
      risk_tier: live.risk_tier,
    };
  });
}

export function canAddTickerToWatchlist(
  currentItems: readonly WatchlistItem[],
  candidateTicker: string,
  planTier: PlanTier,
): { allowed: boolean; reason?: "duplicate" | "limit_reached" | "invalid" } {
  const normalized = normalizeTicker(candidateTicker);
  if (!normalized || normalized.length < 2) {
    return { allowed: false, reason: "invalid" };
  }
  const alreadyWatched = currentItems.some((item) => item.ticker === normalized);
  if (alreadyWatched) {
    return { allowed: true, reason: "duplicate" };
  }
  if (planTier === "FREE" && currentItems.length >= FREE_WATCHLIST_LIMIT) {
    return { allowed: false, reason: "limit_reached" };
  }
  return { allowed: true };
}

export function createSessionFromProfile(
  profile: AuthUserProfile,
  accessToken: string,
): WebUserSession {
  const email = profile.email.trim();
  const fallbackName = email.split("@")[0] || email;
  return {
    mode: "jwt",
    email,
    fullName: profile.full_name?.trim() || fallbackName,
    planTier: profile.plan_tier,
    accessToken,
    telegramConnected: profile.telegram_connected,
    proExpiresAt: profile.pro_expires_at,
  };
}

export function createSessionFromAuthResponse(
  response: AuthTokenResponse,
): WebUserSession {
  return createSessionFromProfile(response.user, response.access_token);
}

export function formatCountdownMmSs(seconds: number): string {
  const clamped = Math.max(0, Math.floor(seconds));
  const mins = Math.floor(clamped / 60);
  const secs = clamped % 60;
  return `${String(mins).padStart(2, "0")}:${String(secs).padStart(2, "0")}`;
}

export function loadStoredSession(): WebUserSession | null {
  if (typeof window === "undefined") return null;
  try {
    const raw = window.localStorage.getItem(SESSION_STORAGE_KEY);
    if (!raw) return null;
    const parsed = JSON.parse(raw) as Partial<WebUserSession>;
    if (
      typeof parsed.email === "string" &&
      parsed.email.trim().length > 0 &&
      (parsed.mode === "local" || parsed.mode === "jwt") &&
      (parsed.planTier === "FREE" || parsed.planTier === "PRO")
    ) {
      return {
        mode: parsed.mode,
        email: parsed.email,
        fullName: typeof parsed.fullName === "string" ? parsed.fullName : parsed.email,
        planTier: parsed.planTier,
        accessToken: typeof parsed.accessToken === "string" ? parsed.accessToken : undefined,
        telegramConnected: Boolean(parsed.telegramConnected),
        proExpiresAt: typeof parsed.proExpiresAt === "string" ? parsed.proExpiresAt : null,
      };
    }
    return null;
  } catch {
    return null;
  }
}

export function saveStoredSession(session: WebUserSession | null): void {
  if (typeof window === "undefined") return;
  try {
    if (session === null) {
      window.localStorage.removeItem(SESSION_STORAGE_KEY);
    } else {
      window.localStorage.setItem(SESSION_STORAGE_KEY, JSON.stringify(session));
    }
  } catch {
    // Ignore storage quota / privacy mode errors.
  }
}

export function loadStoredLocalWatchlist(): WatchlistItem[] {
  if (typeof window === "undefined") return [];
  try {
    const raw = window.localStorage.getItem(LOCAL_WATCHLIST_STORAGE_KEY);
    if (!raw) return [];
    const parsed = JSON.parse(raw) as unknown;
    if (!Array.isArray(parsed)) return [];
    return parsed as WatchlistItem[];
  } catch {
    return [];
  }
}

export function saveStoredLocalWatchlist(items: readonly WatchlistItem[]): void {
  if (typeof window === "undefined") return;
  try {
    window.localStorage.setItem(LOCAL_WATCHLIST_STORAGE_KEY, JSON.stringify(items));
  } catch {
    // Ignore storage quota / privacy mode errors.
  }
}
