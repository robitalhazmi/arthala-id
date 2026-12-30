import { describe, expect, it, vi } from "vitest";

import { ArthalaApiClient } from "@/lib/api/client";
import type {
  AuthTokenResponse,
  DividendCalendarItem,
  PortfolioRecommendationsResponse,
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

describe("v2 portfolio risk & diversification recommender client and i18n", () => {
  const MOCK_REC_RESPONSE: PortfolioRecommendationsResponse = {
    risk_profile: "INCOME",
    source: "watchlist",
    analyzed_tickers: ["BBCA", "BBRI"],
    universe_size: 8,
    portfolio_profile: {
      watched_count: 2,
      sector_count: 1,
      hhi_index: 1.0,
      diversification_score: 29.8,
      concentration_tier: "HIGH",
      dominant_sector: "Financials",
      dominant_sector_weight_pct: 100,
      avg_distress_prob: 0.008,
      avg_dividend_yield_pct: 6.4,
      avg_roe_pct: 20.0,
      avg_per_ttm: 10.3,
      avg_pbv: 2.1,
      risk_tier_counts: { SAFE: 2, WATCH: 0, HIGH_RISK: 0 },
      sector_breakdown: [
        { sector: "Financials", count: 2, weight_pct: 100, tickers: ["BBCA", "BBRI"] },
      ],
      summary_en: "High Financials concentration (100%).",
      summary_id: "Konsentrasi sektor Financials tinggi (100%).",
    },
    recommendations: [
      {
        ticker: "ASII",
        company_name: "PT Astra International Tbk",
        sector: "Industrials",
        sub_sector: "Conglomerates",
        close_price: 5550,
        daily_change_pct: 0.8,
        per_ttm: 7.8,
        pbv: 1.05,
        roe_pct: 15.2,
        dividend_yield_pct: 7.0,
        altman_z_score: 5.8,
        distress_prob: 0.008,
        risk_tier: "SAFE",
        dividend_safety_tier: "SAFE",
        dividend_cut_prob: 0.007,
        match_score: 91.2,
        cosine_similarity: 0.985,
        diversification_gain: 1.0,
        projected_hhi: 0.5556,
        projected_hhi_delta: 0.4444,
        diversifies_sector: true,
        reasons_en: ["Adds Industrials exposure outside Financials"],
        reasons_id: ["Menambah diversifikasi sektor Industrials di luar Financials"],
      },
    ],
    generated_at_utc: "2026-12-30T08:00:00Z",
  };

  it("calls authenticated watchlist and public screener recommendation endpoints cleanly", async () => {
    const fetchMock = vi.fn<typeof fetch>(
      async () =>
        new Response(JSON.stringify(MOCK_REC_RESPONSE), {
          status: 200,
          headers: { "content-type": "application/json" },
        }),
    );
    const client = new ArthalaApiClient({
      baseUrl: "https://arthala-api.example.com",
      fetchImpl: fetchMock,
    });

    const authRes = await client.getWatchlistRecommendations("jwt-tok", {
      risk_profile: "INCOME",
      limit: 5,
    });
    expect(authRes.recommendations[0]?.ticker).toBe("ASII");
    expect(fetchMock).toHaveBeenCalledWith(
      "https://arthala-api.example.com/v1/watchlist/recommendations?risk_profile=INCOME&limit=5",
      expect.objectContaining({ method: "GET" }),
    );
    const firstCallInit = fetchMock.mock.calls[0]?.[1];
    const authHeaders = firstCallInit?.headers as Headers;
    expect(authHeaders.get("Authorization")).toBe("Bearer jwt-tok");

    await client.getScreenerRecommendations({
      tickers: ["bbca.jk", "BBRI"],
      risk_profile: "BALANCED",
      limit: 6,
    });
    expect(fetchMock).toHaveBeenLastCalledWith(
      "https://arthala-api.example.com/v1/screener/recommendations?tickers=BBCA%2CBBRI&risk_profile=BALANCED&limit=6",
      expect.objectContaining({ method: "GET" }),
    );
  });

  it("provides complete bilingual EN and ID copy for v2 portfolio recommender", () => {
    for (const dict of [enMessages, idMessages]) {
      const rec = dict.watchlistPage.recommender;
      expect(rec.title).toBeTruthy();
      expect(rec.profiles.BALANCED).toBeTruthy();
      expect(rec.profiles.CONSERVATIVE).toBeTruthy();
      expect(rec.profiles.INCOME).toBeTruthy();
      expect(rec.profiles.GROWTH).toBeTruthy();
      expect(rec.concentration.EMPTY).toBeTruthy();
      expect(rec.concentration.WELL_DIVERSIFIED).toBeTruthy();
      expect(rec.concentration.MODERATE).toBeTruthy();
      expect(rec.concentration.HIGH).toBeTruthy();
      expect(rec.candidate.matchScore).toContain("{score}");
      expect(rec.candidate.hhiReduction).toContain("{delta}");
    }
  });
});

describe("v2 Pro Developer API Tier client & i18n (Task 6.4)", () => {
  it("calls developer keys CRUD and usage metering endpoints with Bearer auth", async () => {
    const fetchMock = vi.fn<typeof fetch>(async (input) => {
      const url = String(input);
      if (url.includes("/v1/developer/usage")) {
        return new Response(
          JSON.stringify({
            days: 14,
            plan_tier: "PRO",
            is_pro_active: true,
            rate_limit_per_min: 120,
            daily_quota: 10000,
            requests_today: 42,
            daily_remaining: 9958,
            total_requests_window: 128,
            total_errors_window: 1,
            total_rate_limited_window: 0,
            avg_latency_ms: 18.4,
            daily: [],
            by_endpoint: [
              {
                endpoint_group: "screener",
                request_count: 100,
                error_count: 0,
                rate_limited_count: 0,
                avg_latency_ms: 14.2,
              },
            ],
            generated_at_utc: "2026-12-30T10:00:00Z",
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        );
      }
      if (url.endsWith("/v1/developer/keys/key-1")) {
        return new Response(JSON.stringify({ revoked: true, key_id: "key-1" }), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      }
      return new Response(
        JSON.stringify({
          key: {
            id: "key-1",
            name: "Quant Notebook",
            key_prefix: "arth_live_00000000",
            scopes: ["screener:read", "predict:write"],
            rate_limit_per_min: 120,
            daily_quota: 10000,
            is_active: true,
            requests_today: 0,
            total_requests: 0,
            last_used_at: null,
            expires_at: null,
            revoked_at: null,
            created_at: "2026-12-30T10:00:00Z",
          },
          api_key: "arth_live_00000000_000000000000",
          curl_example: "curl -H 'X-API-Key: ...' https://arthala-api.example.com/v1/screener",
          tier: {
            plan_tier: "PRO",
            is_pro_active: true,
            max_active_keys: 5,
            active_key_count: 1,
            rate_limit_per_min: 120,
            daily_quota: 10000,
            allowed_scopes: [
              "screener:read",
              "tickers:read",
              "dividends:read",
              "predict:write",
              "watchlist:read",
              "watchlist:write",
            ],
            pro_only_scopes: ["predict:write", "watchlist:write"],
          },
          keys: [],
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    });

    const client = new ArthalaApiClient({
      baseUrl: "https://arthala-api.example.com",
      fetchImpl: fetchMock,
    });

    const created = await client.createDeveloperApiKey(
      { name: "Quant Notebook", scopes: ["screener:read", "predict:write"], expires_in_days: 90 },
      "jwt-pro-tok",
    );
    expect(created.api_key).toContain("arth_live_00000000");
    expect(fetchMock).toHaveBeenCalledWith(
      "https://arthala-api.example.com/v1/developer/keys",
      expect.objectContaining({ method: "POST" }),
    );
    const firstHeaders = fetchMock.mock.calls[0]?.[1]?.headers as Headers;
    expect(firstHeaders.get("Authorization")).toBe("Bearer jwt-pro-tok");

    await client.listDeveloperApiKeys("jwt-pro-tok");
    expect(fetchMock).toHaveBeenLastCalledWith(
      "https://arthala-api.example.com/v1/developer/keys",
      expect.objectContaining({ method: "GET" }),
    );

    const usage = await client.getDeveloperApiUsage("jwt-pro-tok", 14);
    expect(usage.requests_today).toBe(42);
    expect(fetchMock).toHaveBeenLastCalledWith(
      "https://arthala-api.example.com/v1/developer/usage?days=14",
      expect.objectContaining({ method: "GET" }),
    );

    const revoked = await client.revokeDeveloperApiKey("key-1", "jwt-pro-tok");
    expect(revoked.revoked).toBe(true);
    expect(fetchMock).toHaveBeenLastCalledWith(
      "https://arthala-api.example.com/v1/developer/keys/key-1",
      expect.objectContaining({ method: "DELETE" }),
    );
  });

  it("provides complete bilingual EN and ID copy for v2 Developer API console", () => {
    for (const dict of [enMessages, idMessages]) {
      const dev = dict.watchlistPage.developerApi;
      expect(dev.title).toBeTruthy();
      expect(dev.quotaRemaining).toContain("{remaining}");
      expect(dev.keyLimitReached).toContain("{active}");
      expect(dev.keyLimitReached).toContain("{max}");
      expect(dev.scopes["screener:read"]).toBeTruthy();
      expect(dev.scopes["tickers:read"]).toBeTruthy();
      expect(dev.scopes["dividends:read"]).toBeTruthy();
      expect(dev.scopes["watchlist:read"]).toBeTruthy();
      expect(dev.scopes["predict:write"]).toBeTruthy();
      expect(dev.scopes["watchlist:write"]).toBeTruthy();
    }
  });
});
