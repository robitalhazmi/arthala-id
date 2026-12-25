import { describe, expect, it } from "vitest";

import type { AuthTokenResponse, ScreenerItem } from "@/lib/api/types";
import {
  buildOfflineDividendCalendar,
  daysUntilDate,
  filterDividendCalendar,
} from "@/lib/watchlist/calendar";
import {
  buildDefaultLocalWatchlist,
  buildMayarCheckoutUrl,
  canAddTickerToWatchlist,
  createSessionFromAuthResponse,
  createWatchlistItemFromDemo,
  createWatchlistItemFromScreener,
  formatCountdownMmSs,
  FREE_WATCHLIST_LIMIT,
  hydrateWatchlistItemsWithScreener,
} from "@/lib/watchlist/session";

describe("watchlist quota, Mayar CTA, and Telegram countdown helpers", () => {
  it("enforces FREE 5-ticker cap while allowing unlimited tickers for PRO", () => {
    const base = buildDefaultLocalWatchlist();
    expect(base.map((i) => i.ticker)).toEqual(["BBCA", "BBRI", "ASII"]);

    // Adding a duplicate ticker is allowed cleanly as a no-op
    expect(canAddTickerToWatchlist(base, "bbca.jk", "FREE")).toEqual({
      allowed: true,
      reason: "duplicate",
    });

    // Fill up to FREE_WATCHLIST_LIMIT (5)
    const fiveTickers = [
      ...base,
      createWatchlistItemFromDemo("BMRI")!,
      createWatchlistItemFromDemo("TLKM")!,
    ];
    expect(fiveTickers).toHaveLength(FREE_WATCHLIST_LIMIT);

    // 6th ticker blocked on FREE, permitted on PRO
    expect(canAddTickerToWatchlist(fiveTickers, "UNTR", "FREE")).toEqual({
      allowed: false,
      reason: "limit_reached",
    });
    expect(canAddTickerToWatchlist(fiveTickers, "UNTR", "PRO")).toEqual({
      allowed: true,
    });
  });

  it("builds Mayar.id QRIS checkout URL with email metadata or returns null when unconfigured", () => {
    expect(buildMayarCheckoutUrl(null, "user@arthala.id")).toBeNull();
    expect(buildMayarCheckoutUrl("   ", "user@arthala.id")).toBeNull();
    expect(
      buildMayarCheckoutUrl("https://arthala-id.myr.id/pl/pro", "robit@arthala.id"),
    ).toBe("https://arthala-id.myr.id/pl/pro?email=robit%40arthala.id");
  });

  it("formats Telegram single-use token countdown in MM:SS", () => {
    expect(formatCountdownMmSs(900)).toBe("15:00");
    expect(formatCountdownMmSs(65)).toBe("01:05");
    expect(formatCountdownMmSs(0)).toBe("00:00");
    expect(formatCountdownMmSs(-10)).toBe("00:00");
  });

  it("hydrates stale local watchlist items with live screener prices while keeping alert toggles", () => {
    const staleLocal = buildDefaultLocalWatchlist().map((item) =>
      item.ticker === "BBCA"
        ? { ...item, alert_on_anomaly: false, alert_on_dividend: false }
        : item,
    );
    const liveScreener: ScreenerItem[] = [
      {
        ticker: "BBCA",
        company_name: "PT Bank Central Asia Tbk",
        sector: "Financials",
        sub_sector: "Banks",
        listing_board: "Main",
        special_notations: [],
        as_of_date: "2026-12-23",
        close_price: 5950,
        daily_change_pct: -0.4184,
        volume: 97_035_900,
        market_cap_idr: 730_906_463_326_604,
        ttm_eps: 490.7772,
        per_ttm: 12.1236,
        pbv: 2.5789,
        roe_pct: 21.2716,
        der: 4.791,
        rev_growth_yoy_pct: null,
        net_inc_growth_yoy_pct: null,
        dividend_yield_pct: 6.0672,
        altman_z_score: 6.3779,
        beneish_m_score: -2.4631,
        distress_prob: 0.00814,
        risk_tier: "SAFE",
        model_version: "arthala-distress-lgbm-v2",
      },
    ];

    const hydrated = hydrateWatchlistItemsWithScreener(staleLocal, liveScreener);
    const bbca = hydrated.find((i) => i.ticker === "BBCA");
    const bbri = hydrated.find((i) => i.ticker === "BBRI");

    expect(bbca?.close_price).toBe(5950);
    expect(bbca?.daily_change_pct).toBe(-0.4184);
    expect(bbca?.dividend_yield_pct).toBe(6.0672);
    expect(bbca?.distress_prob).toBe(0.00814);
    expect(bbca?.as_of_date).toBe("2026-12-23");
    // Alert toggles and created_at must be preserved across hydration
    expect(bbca?.alert_on_anomaly).toBe(false);
    expect(bbca?.alert_on_dividend).toBe(false);
    expect(bbca?.alert_on_disclosure).toBe(true);
    // Unmatched ticker retains existing local fields without crashing
    expect(bbri?.close_price).toBe(4850);

    // Direct creation prefers live screener snapshot over offline demo data
    const liveMap = new Map(liveScreener.map((r) => [r.ticker, r]));
    const added = createWatchlistItemFromScreener("bbca.jk", liveMap);
    expect(added?.close_price).toBe(5950);
    expect(added?.dividend_yield_pct).toBe(6.0672);
  });

  it("maps AuthTokenResponse into a live JWT WebUserSession backed by arthala-api", () => {
    const authRes: AuthTokenResponse = {
      access_token: "eyJhbGciOiJIUzI1NiJ9.payload.sig",
      token_type: "bearer",
      expires_in_seconds: 604800,
      user: {
        id: "11111111-1111-1111-1111-111111111111",
        email: "robit@arthala.id",
        full_name: null,
        preferred_lang: "en",
        plan_tier: "FREE",
        is_pro_active: false,
        pro_expires_at: null,
        telegram_connected: false,
      },
    };
    const session = createSessionFromAuthResponse(authRes);
    expect(session).toEqual({
      mode: "jwt",
      email: "robit@arthala.id",
      fullName: "robit",
      planTier: "FREE",
      accessToken: "eyJhbGciOiJIUzI1NiJ9.payload.sig",
      telegramConnected: false,
      proExpiresAt: null,
    });
  });
});

describe("IDX dividend cum-date calendar helpers", () => {
  it("computes signed days until cum-date accurately", () => {
    const ref = new Date("2026-12-21T00:00:00Z");
    expect(daysUntilDate("2026-12-21", ref)).toBe(0);
    expect(daysUntilDate("2026-12-25", ref)).toBe(4);
    expect(daysUntilDate("2026-12-10", ref)).toBe(-11);
  });

  it("filters calendar by upcomingOnly, watchlistOnly, and ticker search", () => {
    const ref = new Date("2026-12-21T00:00:00Z");
    const items = buildOfflineDividendCalendar(ref);

    const upcoming = filterDividendCalendar(items, {
      upcomingOnly: true,
      referenceDate: ref,
    });
    expect(upcoming.length).toBe(6);
    expect(upcoming[0]?.ticker).toBe("BBRI");

    const watchedOnly = filterDividendCalendar(items, {
      upcomingOnly: true,
      watchlistOnly: true,
      watchedTickers: new Set(["BBCA", "ASII"]),
      referenceDate: ref,
    });
    expect(watchedOnly.map((r) => r.ticker)).toEqual(["BBCA", "ASII"]);

    const searched = filterDividendCalendar(items, {
      upcomingOnly: false,
      tickerQuery: "untr",
      referenceDate: ref,
    });
    expect(searched.map((r) => r.ticker)).toEqual(["UNTR"]);
  });
});
