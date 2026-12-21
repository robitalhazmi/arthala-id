import type { DividendCalendarItem } from "@/lib/api/types";
import { normalizeTicker } from "@/lib/format";

function addDaysIso(baseDate: Date, days: number): string {
  const copy = new Date(
    Date.UTC(baseDate.getUTCFullYear(), baseDate.getUTCMonth(), baseDate.getUTCDate()),
  );
  copy.setUTCDate(copy.getUTCDate() + days);
  return copy.toISOString().slice(0, 10);
}

/**
 * Deterministic IDX dividend cum-date calendar anchored around `referenceDate`
 * used as an offline fallback when `arthala-api` is unreachable locally.
 */
export function buildOfflineDividendCalendar(
  referenceDate: Date = new Date(),
): DividendCalendarItem[] {
  const specs: Array<{
    id: number;
    ticker: string;
    company_name: string;
    sector: string;
    fiscal_year: number;
    dps: number;
    offsetDays: number;
    payout: number;
    close: number;
    yieldPct: number;
    risk: "SAFE" | "WATCH" | "HIGH_RISK";
  }> = [
    {
      id: 101,
      ticker: "BBRI",
      company_name: "PT Bank Rakyat Indonesia (Persero) Tbk",
      sector: "Financials",
      fiscal_year: 2026,
      dps: 135,
      offsetDays: 4,
      payout: 74.5,
      close: 4850,
      yieldPct: 6.82,
      risk: "SAFE",
    },
    {
      id: 102,
      ticker: "BBCA",
      company_name: "PT Bank Central Asia Tbk",
      sector: "Financials",
      fiscal_year: 2026,
      dps: 85,
      offsetDays: 9,
      payout: 68.4,
      close: 10250,
      yieldPct: 2.95,
      risk: "SAFE",
    },
    {
      id: 103,
      ticker: "ADRO",
      company_name: "PT Alamtri Resources Indonesia Tbk",
      sector: "Energy",
      fiscal_year: 2026,
      dps: 192,
      offsetDays: 14,
      payout: 58.2,
      close: 2540,
      yieldPct: 9.45,
      risk: "SAFE",
    },
    {
      id: 104,
      ticker: "ASII",
      company_name: "PT Astra International Tbk",
      sector: "Industrials",
      fiscal_year: 2026,
      dps: 118,
      offsetDays: 21,
      payout: 52.0,
      close: 5175,
      yieldPct: 8.15,
      risk: "SAFE",
    },
    {
      id: 105,
      ticker: "UNTR",
      company_name: "PT United Tractors Tbk",
      sector: "Industrials",
      fiscal_year: 2026,
      dps: 720,
      offsetDays: 28,
      payout: 49.5,
      close: 26850,
      yieldPct: 8.65,
      risk: "SAFE",
    },
    {
      id: 106,
      ticker: "TLKM",
      company_name: "PT Telkom Indonesia (Persero) Tbk",
      sector: "Infrastructures",
      fiscal_year: 2026,
      dps: 178,
      offsetDays: 36,
      payout: 72.0,
      close: 2980,
      yieldPct: 5.98,
      risk: "SAFE",
    },
    {
      id: 107,
      ticker: "BMRI",
      company_name: "PT Bank Mandiri (Persero) Tbk",
      sector: "Financials",
      fiscal_year: 2025,
      dps: 354,
      offsetDays: -12,
      payout: 60.0,
      close: 6750,
      yieldPct: 5.25,
      risk: "SAFE",
    },
    {
      id: 108,
      ticker: "UNVR",
      company_name: "PT Unilever Indonesia Tbk",
      sector: "Consumer Non-Cyclicals",
      fiscal_year: 2025,
      dps: 77,
      offsetDays: -24,
      payout: 95.0,
      close: 1890,
      yieldPct: 5.82,
      risk: "WATCH",
    },
  ];

  return specs.map((s) => ({
    id: s.id,
    ticker: s.ticker,
    company_name: s.company_name,
    sector: s.sector,
    fiscal_year: s.fiscal_year,
    dividend_per_share: s.dps,
    currency: "IDR",
    cum_date: addDaysIso(referenceDate, s.offsetDays),
    ex_date: addDaysIso(referenceDate, s.offsetDays + 1),
    recording_date: addDaysIso(referenceDate, s.offsetDays + 2),
    payment_date: addDaysIso(referenceDate, s.offsetDays + 18),
    payout_ratio_pct: s.payout,
    dividend_safety_tier: s.risk === "SAFE" ? "SAFE" : "WATCH",
    close_price: s.close,
    dividend_yield_pct: s.yieldPct,
    risk_tier: s.risk,
  }));
}

export function daysUntilDate(
  isoDate: string,
  referenceDate: Date = new Date(),
): number | null {
  const target = new Date(`${isoDate}T00:00:00Z`);
  if (Number.isNaN(target.getTime())) return null;
  const refUtc = Date.UTC(
    referenceDate.getUTCFullYear(),
    referenceDate.getUTCMonth(),
    referenceDate.getUTCDate(),
  );
  return Math.round((target.getTime() - refUtc) / 86_400_000);
}

export function filterDividendCalendar(
  items: readonly DividendCalendarItem[],
  options: {
    upcomingOnly?: boolean;
    watchlistOnly?: boolean;
    watchedTickers?: ReadonlySet<string>;
    tickerQuery?: string;
    referenceDate?: Date;
  },
): DividendCalendarItem[] {
  const ref = options.referenceDate ?? new Date();
  const q = normalizeTicker(options.tickerQuery ?? "");

  return items
    .filter((item) => {
      if (options.upcomingOnly) {
        const diff = daysUntilDate(item.cum_date, ref);
        if (diff === null || diff < 0) return false;
      }
      if (options.watchlistOnly && options.watchedTickers) {
        if (!options.watchedTickers.has(item.ticker)) return false;
      }
      if (q && !item.ticker.includes(q)) {
        return false;
      }
      return true;
    })
    .sort((a, b) => a.cum_date.localeCompare(b.cum_date));
}
