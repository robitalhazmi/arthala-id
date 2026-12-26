import { describe, expect, it } from "vitest";

import {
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
