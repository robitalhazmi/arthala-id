"use client";

import { CalendarDays } from "lucide-react";

import { DividendSafetyBadge } from "@/components/watchlist/DividendSafetyBadge";
import type { DividendItem } from "@/lib/api/types";
import { formatDate, formatIdr, formatPercent } from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";

export function DividendHistoryCard({ dividends }: { dividends: DividendItem[] }) {
  const { locale, t } = useLocale();

  return (
    <section className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5 sm:p-6">
      <div className="flex items-start gap-2.5">
        <span className="flex h-9 w-9 shrink-0 items-center justify-center rounded-xl border border-emerald-500/30 bg-emerald-500/12 text-emerald-400">
          <CalendarDays className="h-5 w-5" aria-hidden="true" />
        </span>
        <div>
          <h2 className="text-base font-bold text-white">
            {t.tickerPage.dividends.title}
          </h2>
          <p className="mt-0.5 text-xs text-slate-400">
            {t.tickerPage.dividends.subtitle}
          </p>
        </div>
      </div>

      {dividends.length === 0 ? (
        <p className="mt-4 text-xs text-slate-400">{t.tickerPage.dividends.empty}</p>
      ) : (
        <div className="mt-4 overflow-x-auto">
          <table className="w-full border-collapse text-left text-xs">
            <thead>
              <tr className="border-b border-slate-800 text-[11px] font-semibold tracking-wider text-slate-400 uppercase">
                <th className="py-2 pr-3">{t.tickerPage.dividends.columns.year}</th>
                <th className="px-3 py-2 text-right">{t.tickerPage.dividends.columns.dps}</th>
                <th className="px-3 py-2">{t.tickerPage.dividends.columns.cumDate}</th>
                <th className="px-3 py-2">{t.tickerPage.dividends.columns.exDate}</th>
                <th className="px-3 py-2">{t.tickerPage.dividends.columns.paymentDate}</th>
                <th className="px-3 py-2 text-right">
                  {t.tickerPage.dividends.columns.payoutRatio}
                </th>
                <th className="py-2 pl-3 text-right">
                  {t.tickerPage.dividends.columns.safety}
                </th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70 font-mono tabular-nums">
              {dividends.map((div) => (
                <tr key={div.id} className="hover:bg-slate-900/60">
                  <td className="py-2.5 pr-3 font-semibold text-white">
                    {div.fiscal_year ?? "—"}
                  </td>
                  <td className="px-3 py-2.5 text-right font-semibold text-emerald-300 whitespace-nowrap">
                    {formatIdr(div.dividend_per_share, locale)}
                  </td>
                  <td className="px-3 py-2.5 text-slate-200 whitespace-nowrap">
                    {formatDate(div.cum_date, locale)}
                  </td>
                  <td className="px-3 py-2.5 text-slate-400 whitespace-nowrap">
                    {formatDate(div.ex_date, locale)}
                  </td>
                  <td className="px-3 py-2.5 text-slate-400 whitespace-nowrap">
                    {formatDate(div.payment_date, locale)}
                  </td>
                  <td className="px-3 py-2.5 text-right text-slate-200 whitespace-nowrap">
                    {formatPercent(div.payout_ratio_pct, locale, { decimals: 1 })}
                  </td>
                  <td className="py-2.5 pl-3 text-right whitespace-nowrap">
                    <DividendSafetyBadge
                      tier={div.dividend_safety_tier}
                      cutProb={div.dividend_cut_prob}
                    />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}
