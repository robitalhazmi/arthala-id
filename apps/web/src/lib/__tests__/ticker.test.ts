import { describe, expect, it } from "vitest";

import type { OhlcvPoint, QuarterlyFinancialItem } from "@/lib/api/types";
import {
  classifyAccrualsRatio,
  classifyAltmanZ,
  classifyBeneishM,
  computeAccrualsRatio,
  filterOhlcvByRange,
  formatQuarterLabel,
  sortFinancialsChronological,
} from "@/lib/ticker/forensic";

function makeOhlcvSeries(days: number): OhlcvPoint[] {
  const out: OhlcvPoint[] = [];
  const start = new Date("2026-01-02T00:00:00Z");
  for (let i = 0; i < days; i += 1) {
    const dt = new Date(start.getTime() + i * 86_400_000);
    out.push({
      trade_date: dt.toISOString().slice(0, 10),
      open: 5900,
      high: 6000,
      low: 5850,
      close: 5950,
      volume: 50_000_000,
      daily_change_pct: 0.42,
    });
  }
  return out;
}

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

describe("ticker deep-dive OHLCV & quarterly series helpers", () => {
  it("slices OHLCV series by timeframe and sorts quarterly financials chronologically", () => {
    const series = makeOhlcvSeries(200);
    expect(filterOhlcvByRange(series, "1M")).toHaveLength(22);
    expect(filterOhlcvByRange(series, "3M")).toHaveLength(66);
    expect(filterOhlcvByRange(series, "6M")).toHaveLength(132);
    expect(filterOhlcvByRange(series, "1Y")).toHaveLength(200);

    const quarters: QuarterlyFinancialItem[] = [
      {
        fiscal_year: 2026,
        fiscal_quarter: 3,
        revenue_idr: 30_000,
        net_income_idr: 14_000,
        operating_cf_idr: 15_000,
        total_assets_idr: 1_500_000,
        total_liabilities_idr: 1_200_000,
        total_equity_idr: 300_000,
        short_term_debt_idr: 10_000,
        eps: 120,
        filing_date: "2026-10-30",
      },
      {
        fiscal_year: 2024,
        fiscal_quarter: 4,
        revenue_idr: 26_000,
        net_income_idr: 12_000,
        operating_cf_idr: 13_000,
        total_assets_idr: 1_350_000,
        total_liabilities_idr: 1_100_000,
        total_equity_idr: 250_000,
        short_term_debt_idr: 9_000,
        eps: 105,
        filing_date: "2025-02-28",
      },
      {
        fiscal_year: 2025,
        fiscal_quarter: 2,
        revenue_idr: 28_000,
        net_income_idr: 13_000,
        operating_cf_idr: 14_000,
        total_assets_idr: 1_420_000,
        total_liabilities_idr: 1_150_000,
        total_equity_idr: 270_000,
        short_term_debt_idr: 9_500,
        eps: 112,
        filing_date: "2025-07-31",
      },
    ];
    const sorted = sortFinancialsChronological(quarters);
    expect(formatQuarterLabel(sorted[0]!)).toBe("Q4 '24");
    expect(formatQuarterLabel(sorted.at(-1)!)).toBe("Q3 '26");
  });
});
