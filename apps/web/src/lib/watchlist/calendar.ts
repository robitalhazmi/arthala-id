import type { DividendCalendarItem } from "@/lib/api/types";
import { normalizeTicker } from "@/lib/format";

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
