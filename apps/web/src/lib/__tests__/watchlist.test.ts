import { describe, expect, it } from "vitest";

import type {
  AuthTokenResponse,
  DividendCalendarItem,
  ScreenerItem,
  TickerDetailResponse,
} from "@/lib/api/types";
import { daysUntilDate, filterDividendCalendar } from "@/lib/watchlist/calendar";
import {
  buildMayarCheckoutUrl,
  canAddTickerToWatchlist,
  createSessionFromAuthResponse,
  createWatchlistItemFromScreener,
  createWatchlistItemFromTickerDetail,
  formatCountdownMmSs,
  FREE_WATCHLIST_LIMIT,
  hydrateWatchlistItemsWithScreener,
} from "@/lib/watchlist/session";
import enMessages from "@/messages/en.json";
import idMessages from "@/messages/id.json";

const LIVE_BBCA_SCREENER: ScreenerItem = {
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
  rev_growth_yoy_pct: 2.3525,
  net_inc_growth_yoy_pct: 4.7803,
  dividend_yield_pct: 6.0672,
  altman_z_score: 6.3779,
  beneish_m_score: -2.4631,
  distress_prob: 0.00458,
  risk_tier: "SAFE",
  model_version: "arthala-distress-lgbm-v2",
};

describe("watchlist quota, Mayar CTA, and Telegram countdown helpers", () => {
  it("enforces FREE 5-ticker cap while allowing unlimited tickers for PRO", () => {
    const base = ["BBCA", "BBRI", "ASII"].map(
      (ticker) => createWatchlistItemFromScreener(ticker)!,
    );
    expect(base.map((i) => i.ticker)).toEqual(["BBCA", "BBRI", "ASII"]);
    // Without live screener data, no fabricated demo prices or company names are attached
    expect(base[0]?.close_price).toBeNull();
    expect(base[0]?.company_name).toBe("BBCA");

    // Adding a duplicate ticker is allowed cleanly as a no-op
    expect(canAddTickerToWatchlist(base, "bbca.jk", "FREE")).toEqual({
      allowed: true,
      reason: "duplicate",
    });

    // Fill up to FREE_WATCHLIST_LIMIT (5)
    const fiveTickers = [
      ...base,
      createWatchlistItemFromScreener("BMRI")!,
      createWatchlistItemFromScreener("TLKM")!,
    ];
    expect(fiveTickers).toHaveLength(FREE_WATCHLIST_LIMIT);

    // 6th ticker blocked on FREE, permitted on PRO
    expect(canAddTickerToWatchlist(fiveTickers, "UNVR", "FREE")).toEqual({
      allowed: false,
      reason: "limit_reached",
    });
    expect(canAddTickerToWatchlist(fiveTickers, "UNVR", "PRO")).toEqual({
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

  it("hydrates local watchlist items with live screener prices and builds items from live ticker details", () => {
    const baseItems = [
      createWatchlistItemFromScreener("BBCA", undefined, {
        alert_on_anomaly: false,
        alert_on_dividend: false,
      })!,
      createWatchlistItemFromScreener("BBRI")!,
    ];

    const hydrated = hydrateWatchlistItemsWithScreener(baseItems, [LIVE_BBCA_SCREENER]);
    const bbca = hydrated.find((i) => i.ticker === "BBCA");
    const bbri = hydrated.find((i) => i.ticker === "BBRI");

    expect(bbca?.close_price).toBe(5950);
    expect(bbca?.daily_change_pct).toBe(-0.4184);
    expect(bbca?.dividend_yield_pct).toBe(6.0672);
    expect(bbca?.distress_prob).toBe(0.00458);
    expect(bbca?.as_of_date).toBe("2026-12-23");
    // Alert toggles must be preserved across hydration
    expect(bbca?.alert_on_anomaly).toBe(false);
    expect(bbca?.alert_on_dividend).toBe(false);
    expect(bbca?.alert_on_disclosure).toBe(true);
    // Unmatched ticker has null market fields rather than fabricated offline prices
    expect(bbri?.close_price).toBeNull();

    // Direct creation uses live screener snapshot when present
    const liveMap = new Map([[LIVE_BBCA_SCREENER.ticker, LIVE_BBCA_SCREENER]]);
    const added = createWatchlistItemFromScreener("bbca.jk", liveMap);
    expect(added?.close_price).toBe(5950);
    expect(added?.dividend_yield_pct).toBe(6.0672);

    // Creation from live TickerDetailResponse uses live profile and latest fields
    const detailFixture: TickerDetailResponse = {
      profile: {
        ticker: "BBCA",
        company_name: "PT Bank Central Asia Tbk",
        sector: "Financials",
        sub_sector: "Banks",
        listing_board: "Main",
        is_banking_sector: true,
        special_notations: [],
        is_active: true,
      },
      latest: {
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
        rev_growth_yoy_pct: 2.3525,
        net_inc_growth_yoy_pct: 4.7803,
        dividend_yield_pct: 6.0672,
        altman_z_score: 6.3779,
        beneish_m_score: -2.4631,
        distress_prob: 0.00458,
        risk_tier: "SAFE",
        model_version: "arthala-distress-lgbm-v2",
        updated_at: "2026-12-25T23:41:50Z",
      },
      shap_top3_en: [],
      shap_top3_id: [],
      price_series: [],
      quarterly_financials: [],
      dividends: [],
    };
    const fromDetail = createWatchlistItemFromTickerDetail(detailFixture);
    expect(fromDetail.ticker).toBe("BBCA");
    expect(fromDetail.close_price).toBe(5950);
    expect(fromDetail.risk_tier).toBe("SAFE");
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
    const items: DividendCalendarItem[] = [
      {
        id: 1,
        ticker: "BBRI",
        company_name: "PT Bank Rakyat Indonesia (Persero) Tbk",
        sector: "Financials",
        fiscal_year: 2025,
        dividend_per_share: 137,
        currency: "IDR",
        cum_date: "2026-12-25",
        ex_date: "2026-12-28",
        recording_date: "2026-12-29",
        payment_date: "2027-01-15",
        payout_ratio_pct: 36.4,
        dividend_safety_tier: "SAFE",
        close_price: 4200,
        dividend_yield_pct: 8.2,
        risk_tier: "SAFE",
      },
      {
        id: 2,
        ticker: "BBCA",
        company_name: "PT Bank Central Asia Tbk",
        sector: "Financials",
        fiscal_year: 2026,
        dividend_per_share: 35,
        currency: "IDR",
        cum_date: "2026-12-30",
        ex_date: "2026-12-31",
        recording_date: "2027-01-04",
        payment_date: "2027-01-18",
        payout_ratio_pct: 7.1,
        dividend_safety_tier: "SAFE",
        close_price: 5950,
        dividend_yield_pct: 6.07,
        risk_tier: "SAFE",
      },
      {
        id: 3,
        ticker: "ASII",
        company_name: "PT Astra International Tbk",
        sector: "Industrials",
        fiscal_year: 2026,
        dividend_per_share: 98,
        currency: "IDR",
        cum_date: "2027-01-05",
        ex_date: "2027-01-06",
        recording_date: "2027-01-07",
        payment_date: "2027-01-25",
        payout_ratio_pct: 13.5,
        dividend_safety_tier: "SAFE",
        close_price: 5175,
        dividend_yield_pct: 7.5,
        risk_tier: "SAFE",
      },
      {
        id: 4,
        ticker: "UNVR",
        company_name: "PT Unilever Indonesia Tbk",
        sector: "Consumer Non-Cyclicals",
        fiscal_year: 2026,
        dividend_per_share: 60,
        currency: "IDR",
        cum_date: "2026-12-11",
        ex_date: "2026-12-14",
        recording_date: "2026-12-15",
        payment_date: "2027-01-01",
        payout_ratio_pct: 40.7,
        dividend_safety_tier: "AT_RISK",
        dividend_cut_prob: 0.682,
        close_price: 1890,
        dividend_yield_pct: 5.8,
        risk_tier: "WATCH",
      },
    ];

    const upcoming = filterDividendCalendar(items, {
      upcomingOnly: true,
      referenceDate: ref,
    });
    expect(upcoming.map((r) => r.ticker)).toEqual(["BBRI", "BBCA", "ASII"]);

    const watchedOnly = filterDividendCalendar(items, {
      upcomingOnly: true,
      watchlistOnly: true,
      watchedTickers: new Set(["BBCA", "ASII"]),
      referenceDate: ref,
    });
    expect(watchedOnly.map((r) => r.ticker)).toEqual(["BBCA", "ASII"]);

    const searched = filterDividendCalendar(items, {
      upcomingOnly: false,
      tickerQuery: "unvr",
      referenceDate: ref,
    });
    expect(searched.map((r) => r.ticker)).toEqual(["UNVR"]);
    expect(searched[0]?.dividend_safety_tier).toBe("AT_RISK");
    expect(searched[0]?.dividend_cut_prob).toBeCloseTo(0.682, 3);
  });

  it("provides bilingual EN and ID labels for v1.5 dividend safety tiers", () => {
    for (const dict of [enMessages, idMessages]) {
      expect(dict.common.dividendSafety.SAFE).toBeTruthy();
      expect(dict.common.dividendSafety.WATCH).toBeTruthy();
      expect(dict.common.dividendSafety.AT_RISK).toBeTruthy();
      expect(dict.common.dividendSafety.pending).toBeTruthy();
      expect(dict.common.dividendSafety.cutProb).toContain("{pct}");
      expect(dict.watchlistPage.calendar.columns.safety).toBeTruthy();
      expect(dict.tickerPage.dividends.columns.safety).toBeTruthy();
    }
  });
});
