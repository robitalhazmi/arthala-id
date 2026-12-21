import { describe, expect, it } from "vitest";

import {
  buildOfflineDividendCalendar,
  daysUntilDate,
  filterDividendCalendar,
} from "@/lib/watchlist/calendar";
import {
  buildDefaultLocalWatchlist,
  buildMayarCheckoutUrl,
  canAddTickerToWatchlist,
  createWatchlistItemFromDemo,
  formatCountdownMmSs,
  FREE_WATCHLIST_LIMIT,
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
