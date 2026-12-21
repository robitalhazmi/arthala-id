"use client";

import Link from "next/link";
import { ArrowDown, ArrowUp, ArrowUpDown } from "lucide-react";

import { RiskTierBadge } from "@/components/screener/RiskTierBadge";
import type { ScreenerItem, ScreenerSortKey, SortDirection } from "@/lib/api/types";
import {
  formatIdr,
  formatIdrCompact,
  formatMultiple,
  formatNumber,
  formatPercent,
} from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";

interface ScreenerTableProps {
  items: ScreenerItem[];
  sortBy: ScreenerSortKey;
  sortDir: SortDirection;
  onSort: (column: ScreenerSortKey) => void;
}

interface ColumnDef {
  key: ScreenerSortKey;
  labelKey:
    | "ticker"
    | "close_price"
    | "market_cap_idr"
    | "per_ttm"
    | "pbv"
    | "roe_pct"
    | "der"
    | "dividend_yield_pct"
    | "altman_z_score"
    | "distress_prob";
  align: "left" | "right";
}

const COLUMNS: readonly ColumnDef[] = [
  { key: "ticker", labelKey: "ticker", align: "left" },
  { key: "close_price", labelKey: "close_price", align: "right" },
  { key: "market_cap_idr", labelKey: "market_cap_idr", align: "right" },
  { key: "per_ttm", labelKey: "per_ttm", align: "right" },
  { key: "pbv", labelKey: "pbv", align: "right" },
  { key: "roe_pct", labelKey: "roe_pct", align: "right" },
  { key: "der", labelKey: "der", align: "right" },
  { key: "dividend_yield_pct", labelKey: "dividend_yield_pct", align: "right" },
  { key: "altman_z_score", labelKey: "altman_z_score", align: "right" },
  { key: "distress_prob", labelKey: "distress_prob", align: "right" },
];

function altmanColor(z: number | null): string {
  if (z === null) return "text-slate-400";
  if (z < 1.81) return "text-rose-400 font-semibold";
  if (z < 2.99) return "text-amber-300";
  return "text-emerald-300";
}

export function ScreenerTable({
  items,
  sortBy,
  sortDir,
  onSort,
}: ScreenerTableProps) {
  const { locale, t } = useLocale();

  return (
    <div className="hidden overflow-hidden rounded-2xl border border-slate-800 bg-[#0c1424] lg:block">
      <div className="overflow-x-auto">
        <table className="w-full border-collapse text-left text-sm">
          <thead>
            <tr className="border-b border-slate-800 bg-slate-950/70 text-[11px] font-semibold tracking-wider text-slate-400 uppercase">
              {COLUMNS.map((col) => {
                const isSorted = sortBy === col.key;
                const ariaSort = isSorted
                  ? sortDir === "asc"
                    ? "ascending"
                    : "descending"
                  : "none";
                return (
                  <th
                    key={col.key}
                    scope="col"
                    aria-sort={ariaSort}
                    className={`px-2 py-3 whitespace-nowrap first:pl-4 last:pr-4 ${
                      col.align === "right" ? "text-right" : "text-left"
                    }`}
                  >
                    <button
                      type="button"
                      onClick={() => onSort(col.key)}
                      data-testid={`sort-col-${col.key}`}
                      className={`inline-flex cursor-pointer items-center gap-1 transition-colors hover:text-white ${
                        isSorted ? "text-emerald-300" : "text-slate-400"
                      }`}
                    >
                      <span>{t.screener.columns[col.labelKey]}</span>
                      {isSorted ? (
                        sortDir === "asc" ? (
                          <ArrowUp className="h-3.5 w-3.5" aria-hidden="true" />
                        ) : (
                          <ArrowDown className="h-3.5 w-3.5" aria-hidden="true" />
                        )
                      ) : (
                        <ArrowUpDown className="h-3 w-3 opacity-50" aria-hidden="true" />
                      )}
                    </button>
                  </th>
                );
              })}
            </tr>
          </thead>

          <tbody className="divide-y divide-slate-800/70">
            {items.map((item) => {
              const change = item.daily_change_pct;
              const changeColor =
                change === null
                  ? "text-slate-400"
                  : change > 0
                    ? "text-emerald-400"
                    : change < 0
                      ? "text-rose-400"
                      : "text-slate-400";

              return (
                <tr
                  key={item.ticker}
                  className="group transition-colors hover:bg-slate-900/70"
                >
                  <td className="py-3 pr-2 pl-4">
                    <Link
                      href={`/ticker/${item.ticker}`}
                      className="block focus:outline-none"
                    >
                      <div className="flex items-center gap-1.5">
                        <span className="font-mono text-sm font-bold text-white transition-colors group-hover:text-emerald-300">
                          {item.ticker}
                        </span>
                        {item.special_notations.length > 0 && (
                          <span
                            title={item.special_notations.join(", ")}
                            className="rounded bg-rose-500/20 px-1.5 py-0.5 font-mono text-[10px] font-bold text-rose-300 ring-1 ring-inset ring-rose-500/40"
                          >
                            {t.screener.fcaBadge} {item.special_notations.join("")}
                          </span>
                        )}
                      </div>
                      <p className="mt-0.5 max-w-[148px] truncate text-xs text-slate-400">
                        {item.company_name}
                      </p>
                      {item.sector && (
                        <p className="text-[11px] text-slate-500">{item.sector}</p>
                      )}
                    </Link>
                  </td>

                  <td className="px-2 py-3 text-right font-mono whitespace-nowrap tabular-nums">
                    <div className="text-xs font-semibold text-white">
                      {formatIdr(item.close_price, locale)}
                    </div>
                    <div className={`text-[11px] font-medium ${changeColor}`}>
                      {formatPercent(change, locale, { signed: true })}
                    </div>
                  </td>

                  <td className="px-2 py-3 text-right font-mono text-xs text-slate-200 whitespace-nowrap tabular-nums">
                    {formatIdrCompact(item.market_cap_idr, locale)}
                  </td>

                  <td className="px-2 py-3 text-right font-mono text-xs text-slate-200 whitespace-nowrap tabular-nums">
                    {formatMultiple(item.per_ttm, locale)}
                  </td>

                  <td className="px-2 py-3 text-right font-mono text-xs text-slate-200 whitespace-nowrap tabular-nums">
                    {formatMultiple(item.pbv, locale)}
                  </td>

                  <td className="px-2 py-3 text-right font-mono text-xs text-slate-200 whitespace-nowrap tabular-nums">
                    {formatPercent(item.roe_pct, locale, { decimals: 1 })}
                  </td>

                  <td className="px-2 py-3 text-right font-mono text-xs text-slate-200 whitespace-nowrap tabular-nums">
                    {formatMultiple(item.der, locale)}
                  </td>

                  <td className="px-2 py-3 text-right font-mono text-xs whitespace-nowrap tabular-nums">
                    <span
                      className={
                        (item.dividend_yield_pct ?? 0) >= 5
                          ? "font-semibold text-emerald-300"
                          : "text-slate-200"
                      }
                    >
                      {formatPercent(item.dividend_yield_pct, locale)}
                    </span>
                  </td>

                  <td
                    className={`px-2 py-3 text-right font-mono text-xs whitespace-nowrap tabular-nums ${altmanColor(item.altman_z_score)}`}
                  >
                    {formatNumber(item.altman_z_score, locale, 2)}
                  </td>

                  <td className="py-3 pr-4 pl-2 text-right whitespace-nowrap">
                    <RiskTierBadge tier={item.risk_tier} />
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
}
