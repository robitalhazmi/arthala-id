import { describe, expect, it } from "vitest";

import { OFFLINE_DEMO_SCREENER_ITEMS } from "@/lib/screener/demoData";
import {
  applyLocalScreenerQuery,
  applyScreenerPreset,
  countActiveFilters,
  DEFAULT_SCREENER_FILTERS,
  parseOptionalNumber,
  toScreenerQueryParams,
} from "@/lib/screener/query";

describe("screener query & filter state helpers", () => {
  it("parses decimal and comma numbers while ignoring blank or invalid inputs", () => {
    expect(parseOptionalNumber("12.5")).toBe(12.5);
    expect(parseOptionalNumber(" 4,75 ")).toBe(4.75);
    expect(parseOptionalNumber("")).toBeUndefined();
    expect(parseOptionalNumber("abc")).toBeUndefined();
  });

  it("serializes active filters into GET /v1/screener params and counts them accurately", () => {
    const state = {
      ...DEFAULT_SCREENER_FILTERS,
      q: " bank ",
      sector: "Financials",
      riskTier: "SAFE" as const,
      maxPer: "15",
      minRoe: "15",
      minDividendYield: "4.5",
      onlyFca: false,
    };

    expect(countActiveFilters(DEFAULT_SCREENER_FILTERS)).toBe(0);
    expect(countActiveFilters(state)).toBe(6);

    const params = toScreenerQueryParams(state);
    expect(params).toMatchObject({
      q: "bank",
      sector: "Financials",
      risk_tier: "SAFE",
      max_per: 15,
      min_roe: 15,
      min_dividend_yield: 4.5,
      only_fca: undefined,
      sort_by: "market_cap_idr",
      sort_dir: "desc",
      page: 1,
      page_size: 25,
    });
  });

  it("applies strategy presets and resets pagination to page 1", () => {
    const valuePreset = applyScreenerPreset("valueDividend", 10);
    expect(valuePreset.riskTier).toBe("SAFE");
    expect(valuePreset.maxPer).toBe("15");
    expect(valuePreset.minDividendYield).toBe("4");
    expect(valuePreset.sortBy).toBe("dividend_yield_pct");
    expect(valuePreset.page).toBe(1);
    expect(valuePreset.pageSize).toBe(10);

    const forensicPreset = applyScreenerPreset("forensicWatch");
    expect(forensicPreset.riskTier).toBe("HIGH_RISK");
    expect(forensicPreset.sortBy).toBe("distress_prob");
  });
});

describe("applyLocalScreenerQuery (offline IDX fallback engine)", () => {
  it("filters by sector, valuation, profitability, leverage, yield, and risk tier", () => {
    const result = applyLocalScreenerQuery(OFFLINE_DEMO_SCREENER_ITEMS, {
      risk_tier: "SAFE",
      max_per: 15,
      min_roe: 15,
      max_der: 2.0,
      min_dividend_yield: 5,
      sort_by: "dividend_yield_pct",
      sort_dir: "desc",
      page: 1,
      page_size: 25,
    });

    const tickers = result.items.map((item) => item.ticker);
    expect(tickers).toEqual(["ADRO", "UNTR", "ASII", "TLKM"]);
    expect(result.total).toBe(4);
    expect(result.sectors.length).toBeGreaterThanOrEqual(5);
  });

  it("filters IDX Notasi Khusus / FCA issuers and sorts NULLS LAST cleanly", () => {
    const fca = applyLocalScreenerQuery(OFFLINE_DEMO_SCREENER_ITEMS, {
      only_fca: true,
    });
    expect(fca.items.map((i) => i.ticker)).toEqual(["WSKT"]);
    expect(fca.items[0]?.special_notations).toEqual(["E", "L", "X"]);

    const withNull = [
      ...OFFLINE_DEMO_SCREENER_ITEMS.slice(0, 2),
      { ...OFFLINE_DEMO_SCREENER_ITEMS[0]!, ticker: "NULLX", per_ttm: null },
    ];
    const sortedAsc = applyLocalScreenerQuery(withNull, {
      sort_by: "per_ttm",
      sort_dir: "asc",
    });
    expect(sortedAsc.items.at(-1)?.ticker).toBe("NULLX");
  });

  it("paginates deterministically across pages", () => {
    const p1 = applyLocalScreenerQuery(OFFLINE_DEMO_SCREENER_ITEMS, {
      sort_by: "market_cap_idr",
      sort_dir: "desc",
      page: 1,
      page_size: 5,
    });
    const p2 = applyLocalScreenerQuery(OFFLINE_DEMO_SCREENER_ITEMS, {
      sort_by: "market_cap_idr",
      sort_dir: "desc",
      page: 2,
      page_size: 5,
    });

    expect(p1.total).toBe(OFFLINE_DEMO_SCREENER_ITEMS.length);
    expect(p1.total_pages).toBe(3);
    expect(p1.items).toHaveLength(5);
    expect(p2.items).toHaveLength(5);
    expect(p1.items[0]?.ticker).toBe("BBCA");
    expect(p2.items[0]?.ticker).not.toBe(p1.items[0]?.ticker);
  });
});
