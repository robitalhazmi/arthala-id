import type { OhlcvPoint, QuarterlyFinancialItem } from "@/lib/api/types";

export type ChartTimeframe = "1M" | "3M" | "6M" | "1Y";

export type AltmanZone = "safe" | "grey" | "distress" | "bank_adjusted" | "unknown";
export type BeneishZone = "clean" | "elevated" | "unknown";
export type AccrualsZone = "cash_backed" | "neutral" | "high_accruals" | "unknown";

const RANGE_TRADING_DAYS: Record<ChartTimeframe, number> = {
  "1M": 22,
  "3M": 66,
  "6M": 132,
  "1Y": 260,
};

export function classifyAltmanZ(
  zScore: number | null | undefined,
  isBankingSector: boolean,
): AltmanZone {
  if (zScore === null || zScore === undefined || !Number.isFinite(zScore)) {
    return "unknown";
  }
  if (isBankingSector) {
    return "bank_adjusted";
  }
  if (zScore >= 2.99) return "safe";
  if (zScore >= 1.81) return "grey";
  return "distress";
}

export function classifyBeneishM(mScore: number | null | undefined): BeneishZone {
  if (mScore === null || mScore === undefined || !Number.isFinite(mScore)) {
    return "unknown";
  }
  return mScore > -1.78 ? "elevated" : "clean";
}

/**
 * Cash-flow quality formula from Implementation_Plan.md §6.1:
 * Accruals Ratio = (Net Income - Operating Cash Flow) / Total Assets.
 */
export function computeAccrualsRatio(
  latestQuarter: QuarterlyFinancialItem | null | undefined,
): number | null {
  if (!latestQuarter) return null;
  const { net_income_idr: ni, operating_cf_idr: ocf, total_assets_idr: assets } = latestQuarter;
  if (
    ni === null ||
    ocf === null ||
    assets === null ||
    !Number.isFinite(ni) ||
    !Number.isFinite(ocf) ||
    !Number.isFinite(assets) ||
    assets <= 0
  ) {
    return null;
  }
  return (ni - ocf) / assets;
}

export function classifyAccrualsRatio(ratio: number | null): AccrualsZone {
  if (ratio === null || !Number.isFinite(ratio)) return "unknown";
  if (ratio <= 0.0) return "cash_backed";
  if (ratio <= 0.08) return "neutral";
  return "high_accruals";
}

export function sortOhlcvChronological(series: readonly OhlcvPoint[]): OhlcvPoint[] {
  return [...series].sort((a, b) => a.trade_date.localeCompare(b.trade_date));
}

export function filterOhlcvByRange(
  series: readonly OhlcvPoint[],
  range: ChartTimeframe,
): OhlcvPoint[] {
  const ordered = sortOhlcvChronological(series);
  const count = RANGE_TRADING_DAYS[range];
  if (ordered.length <= count) {
    return ordered;
  }
  return ordered.slice(ordered.length - count);
}

export function sortFinancialsChronological(
  rows: readonly QuarterlyFinancialItem[],
): QuarterlyFinancialItem[] {
  return [...rows].sort((a, b) => {
    if (a.fiscal_year !== b.fiscal_year) {
      return a.fiscal_year - b.fiscal_year;
    }
    return a.fiscal_quarter - b.fiscal_quarter;
  });
}

export function formatQuarterLabel(item: Pick<QuarterlyFinancialItem, "fiscal_year" | "fiscal_quarter">): string {
  const shortYear = String(item.fiscal_year).slice(-2);
  return `Q${item.fiscal_quarter} '${shortYear}`;
}
