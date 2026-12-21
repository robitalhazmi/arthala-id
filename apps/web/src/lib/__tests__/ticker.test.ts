import { describe, expect, it } from "vitest";

import { buildOfflineTickerDetail } from "@/lib/ticker/demoDetail";
import {
  classifyAccrualsRatio,
  classifyAltmanZ,
  classifyBeneishM,
  computeAccrualsRatio,
  filterOhlcvByRange,
  formatQuarterLabel,
  sortFinancialsChronological,
} from "@/lib/ticker/forensic";

describe("forensic indicator classifiers", () => {
  it("classifies Altman Z-Score with IDX banking sector awareness", () => {
    expect(classifyAltmanZ(7.25, true)).toBe("bank_adjusted");
    expect(classifyAltmanZ(4.5, false)).toBe("safe");
    expect(classifyAltmanZ(2.2, false)).toBe("grey");
    expect(classifyAltmanZ(1.1, false)).toBe("distress");
    expect(classifyAltmanZ(null, false)).toBe("unknown");
  });

  it("classifies Beneish M-Score using the -1.78 earnings manipulation cutoff", () => {
    expect(classifyBeneishM(-2.55)).toBe("clean");
    expect(classifyBeneishM(-1.78)).toBe("clean");
    expect(classifyBeneishM(-1.14)).toBe("elevated");
    expect(classifyBeneishM(null)).toBe("unknown");
  });

  it("computes and classifies cash-flow accruals ratio accurately", () => {
    const healthy = computeAccrualsRatio({
      fiscal_year: 2026,
      fiscal_quarter: 3,
      revenue_idr: 1000,
      net_income_idr: 200,
      operating_cf_idr: 260,
      total_assets_idr: 2000,
      total_liabilities_idr: 800,
      total_equity_idr: 1200,
      short_term_debt_idr: 100,
      eps: 50,
      filing_date: "2026-10-30",
    });
    expect(healthy).toBeCloseTo(-0.03, 5);
    expect(classifyAccrualsRatio(healthy)).toBe("cash_backed");

    const aggressive = computeAccrualsRatio({
      fiscal_year: 2026,
      fiscal_quarter: 3,
      revenue_idr: 1000,
      net_income_idr: 300,
      operating_cf_idr: -100,
      total_assets_idr: 2000,
      total_liabilities_idr: 1800,
      total_equity_idr: 200,
      short_term_debt_idr: 900,
      eps: 10,
      filing_date: "2026-10-30",
    });
    expect(aggressive).toBeCloseTo(0.2, 5);
    expect(classifyAccrualsRatio(aggressive)).toBe("high_accruals");
  });
});

describe("ticker deep-dive offline preview & series helpers", () => {
  it("builds deterministic BBCA (safe bank) and WSKT (high-risk FCA) payloads with EN/ID SHAP", () => {
    const bbca = buildOfflineTickerDetail("bbca.jk", 180);
    expect(bbca.profile.ticker).toBe("BBCA");
    expect(bbca.profile.is_banking_sector).toBe(true);
    expect(bbca.latest?.risk_tier).toBe("SAFE");
    expect(bbca.price_series).toHaveLength(180);
    expect(bbca.quarterly_financials).toHaveLength(8);
    expect(bbca.shap_top3_en).toHaveLength(3);
    expect(bbca.shap_top3_id).toHaveLength(3);
    expect(bbca.dividends.length).toBeGreaterThan(0);

    const wskt = buildOfflineTickerDetail("WSKT", 180);
    expect(wskt.profile.ticker).toBe("WSKT");
    expect(wskt.profile.special_notations).toEqual(["E", "L", "X"]);
    expect(wskt.latest?.risk_tier).toBe("HIGH_RISK");
    expect(wskt.shap_top3_en[0]?.direction).toBe("increases_risk");
    expect(wskt.shap_top3_id[0]?.reason).toContain("Altman Z-Score");
    expect(wskt.dividends).toHaveLength(0);
  });

  it("slices OHLCV series by timeframe and sorts quarterly financials chronologically", () => {
    const detail = buildOfflineTickerDetail("BBCA", 200);
    expect(filterOhlcvByRange(detail.price_series, "1M")).toHaveLength(22);
    expect(filterOhlcvByRange(detail.price_series, "3M")).toHaveLength(66);
    expect(filterOhlcvByRange(detail.price_series, "6M")).toHaveLength(132);
    expect(filterOhlcvByRange(detail.price_series, "1Y")).toHaveLength(200);

    const reversed = [...detail.quarterly_financials].reverse();
    const sorted = sortFinancialsChronological(reversed);
    expect(formatQuarterLabel(sorted[0]!)).toBe("Q4 '24");
    expect(formatQuarterLabel(sorted.at(-1)!)).toBe("Q3 '26");
  });
});
