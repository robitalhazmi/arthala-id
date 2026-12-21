"use client";

import Link from "next/link";
import { ChevronRight } from "lucide-react";

import { RiskTierBadge } from "@/components/screener/RiskTierBadge";
import type { ScreenerItem } from "@/lib/api/types";
import {
  formatIdr,
  formatIdrCompact,
  formatMultiple,
  formatNumber,
  formatPercent,
} from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";

export function ScreenerMobileCards({ items }: { items: ScreenerItem[] }) {
  const { locale, t } = useLocale();

  return (
    <div className="space-y-3 lg:hidden" data-testid="screener-mobile-cards">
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
          <Link
            key={item.ticker}
            href={`/ticker/${item.ticker}`}
            className="block rounded-2xl border border-slate-800 bg-[#0c1424] p-4 transition-colors hover:border-emerald-500/40"
          >
            <div className="flex items-start justify-between gap-3">
              <div className="min-w-0">
                <div className="flex flex-wrap items-center gap-1.5">
                  <span className="font-mono text-base font-bold text-white">
                    {item.ticker}
                  </span>
                  {item.special_notations.length > 0 && (
                    <span className="rounded bg-rose-500/20 px-1.5 py-0.5 font-mono text-[10px] font-bold text-rose-300 ring-1 ring-inset ring-rose-500/40">
                      {t.screener.fcaBadge} {item.special_notations.join("")}
                    </span>
                  )}
                  <RiskTierBadge tier={item.risk_tier} />
                </div>
                <p className="mt-1 truncate text-xs font-medium text-slate-300">
                  {item.company_name}
                </p>
                {item.sector && (
                  <p className="text-[11px] text-slate-500">{item.sector}</p>
                )}
              </div>

              <div className="shrink-0 text-right font-mono tabular-nums">
                <p className="text-sm font-bold text-white">
                  {formatIdr(item.close_price, locale)}
                </p>
                <p className={`text-xs font-semibold ${changeColor}`}>
                  {formatPercent(change, locale, { signed: true })}
                </p>
              </div>
            </div>

            <dl className="mt-3.5 grid grid-cols-3 gap-2 border-t border-slate-800/80 pt-3 text-xs">
              <div>
                <dt className="text-[10px] text-slate-500 uppercase">
                  {t.screener.columns.market_cap_idr}
                </dt>
                <dd className="mt-0.5 font-mono font-semibold text-slate-200 tabular-nums">
                  {formatIdrCompact(item.market_cap_idr, locale)}
                </dd>
              </div>
              <div>
                <dt className="text-[10px] text-slate-500 uppercase">
                  {t.screener.columns.per_ttm}
                </dt>
                <dd className="mt-0.5 font-mono font-semibold text-slate-200 tabular-nums">
                  {formatMultiple(item.per_ttm, locale)}
                </dd>
              </div>
              <div>
                <dt className="text-[10px] text-slate-500 uppercase">
                  {t.screener.columns.pbv}
                </dt>
                <dd className="mt-0.5 font-mono font-semibold text-slate-200 tabular-nums">
                  {formatMultiple(item.pbv, locale)}
                </dd>
              </div>
              <div>
                <dt className="text-[10px] text-slate-500 uppercase">
                  {t.screener.columns.roe_pct}
                </dt>
                <dd className="mt-0.5 font-mono font-semibold text-slate-200 tabular-nums">
                  {formatPercent(item.roe_pct, locale, { decimals: 1 })}
                </dd>
              </div>
              <div>
                <dt className="text-[10px] text-slate-500 uppercase">
                  {t.screener.columns.dividend_yield_pct}
                </dt>
                <dd
                  className={`mt-0.5 font-mono font-semibold tabular-nums ${
                    (item.dividend_yield_pct ?? 0) >= 5
                      ? "text-emerald-300"
                      : "text-slate-200"
                  }`}
                >
                  {formatPercent(item.dividend_yield_pct, locale)}
                </dd>
              </div>
              <div>
                <dt className="text-[10px] text-slate-500 uppercase">
                  {t.screener.columns.altman_z_score}
                </dt>
                <dd className="mt-0.5 font-mono font-semibold text-slate-200 tabular-nums">
                  {formatNumber(item.altman_z_score, locale, 2)}
                </dd>
              </div>
            </dl>

            <div className="mt-3 flex items-center justify-end gap-1 text-xs font-semibold text-emerald-400">
              <span>{t.common.viewTicker}</span>
              <ChevronRight className="h-3.5 w-3.5" aria-hidden="true" />
            </div>
          </Link>
        );
      })}
    </div>
  );
}
