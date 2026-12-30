"use client";

import { useEffect, useMemo, useState } from "react";
import Link from "next/link";
import { CalendarDays, RefreshCw, Search, WifiOff } from "lucide-react";

import { RiskTierBadge } from "@/components/screener/RiskTierBadge";
import { DividendSafetyBadge } from "@/components/watchlist/DividendSafetyBadge";
import { arthalaApi, type DividendCalendarItem } from "@/lib/api";
import { formatDate, formatIdr, formatPercent } from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";
import { daysUntilDate, filterDividendCalendar } from "@/lib/watchlist/calendar";

interface DividendCalendarPanelProps {
  watchedTickers: ReadonlySet<string>;
}

export function DividendCalendarPanel({ watchedTickers }: DividendCalendarPanelProps) {
  const { locale, t } = useLocale();
  const [upcomingOnly, setUpcomingOnly] = useState(true);
  const [watchlistOnly, setWatchlistOnly] = useState(false);
  const [tickerFilter, setTickerFilter] = useState("");
  const [retryCounter, setRetryCounter] = useState(0);

  const [items, setItems] = useState<DividendCalendarItem[]>([]);
  const [status, setStatus] = useState<"loading" | "ready" | "error">("loading");

  useEffect(() => {
    const controller = new AbortController();
    let cancelled = false;

    async function loadCalendar() {
      setStatus("loading");
      try {
        const res = await arthalaApi.getDividendCalendar(
          { page: 1, page_size: 100 },
          { signal: controller.signal },
        );
        if (!cancelled) {
          setItems(res.items);
          setStatus("ready");
        }
      } catch {
        if (controller.signal.aborted || cancelled) return;
        setItems([]);
        setStatus("error");
      }
    }

    void loadCalendar();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [retryCounter]);

  const visibleItems = useMemo(
    () =>
      filterDividendCalendar(items, {
        upcomingOnly,
        watchlistOnly,
        watchedTickers,
        tickerQuery: tickerFilter,
      }),
    [items, upcomingOnly, watchlistOnly, watchedTickers, tickerFilter],
  );

  function renderCountdown(cumDate: string) {
    const days = daysUntilDate(cumDate);
    if (days === null) return null;
    if (days < 0) {
      return (
        <span className="rounded bg-slate-800 px-1.5 py-0.5 font-mono text-[10px] font-semibold text-slate-400">
          {t.watchlistPage.calendar.cumCountdownPast}
        </span>
      );
    }
    if (days === 0) {
      return (
        <span className="rounded bg-rose-500/20 px-1.5 py-0.5 font-mono text-[10px] font-bold text-rose-300">
          {t.watchlistPage.calendar.cumCountdownToday}
        </span>
      );
    }
    return (
      <span
        className={`rounded px-1.5 py-0.5 font-mono text-[10px] font-bold ${
          days <= 7
            ? "bg-amber-500/20 text-amber-300"
            : "bg-emerald-500/15 text-emerald-300"
        }`}
      >
        {t.watchlistPage.calendar.cumCountdownFuture.replace("{days}", String(days))}
      </span>
    );
  }

  return (
    <section
      data-testid="dividend-calendar-panel"
      className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5 sm:p-6"
    >
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="flex items-start gap-2.5">
          <span className="flex h-9 w-9 shrink-0 items-center justify-center rounded-xl border border-emerald-500/30 bg-emerald-500/12 text-emerald-400">
            <CalendarDays className="h-5 w-5" aria-hidden="true" />
          </span>
          <div>
            <div className="flex flex-wrap items-center gap-2">
              <h2 className="text-base font-bold text-white">
                {t.watchlistPage.calendar.title}
              </h2>
              <span
                data-testid="calendar-source-badge"
                className={`rounded-full border px-2 py-0.5 text-[11px] font-semibold ${
                  status === "ready"
                    ? "border-emerald-500/35 bg-emerald-500/12 text-emerald-300"
                    : status === "loading"
                      ? "border-sky-500/35 bg-sky-500/12 text-sky-300"
                      : "border-rose-500/35 bg-rose-500/12 text-rose-300"
                }`}
              >
                {status === "ready"
                  ? t.screener.liveSourceBadge
                  : status === "loading"
                    ? t.common.loading
                    : t.screener.unavailableBadge}
              </span>
            </div>
            <p className="mt-0.5 text-xs text-slate-400">
              {t.watchlistPage.calendar.subtitle}
            </p>
          </div>
        </div>

        {/* Calendar Filter Controls */}
        <div className="flex flex-wrap items-center gap-2">
          <div className="inline-flex rounded-xl border border-slate-800 bg-slate-950/80 p-1 text-xs">
            <button
              type="button"
              onClick={() => setUpcomingOnly(true)}
              data-testid="calendar-filter-upcoming"
              className={`cursor-pointer rounded-lg px-2.5 py-1 font-semibold transition-colors ${
                upcomingOnly
                  ? "bg-emerald-500 text-slate-950"
                  : "text-slate-300 hover:text-white"
              }`}
            >
              {t.watchlistPage.calendar.upcomingOnly}
            </button>
            <button
              type="button"
              onClick={() => setUpcomingOnly(false)}
              data-testid="calendar-filter-all"
              className={`cursor-pointer rounded-lg px-2.5 py-1 font-semibold transition-colors ${
                !upcomingOnly
                  ? "bg-emerald-500 text-slate-950"
                  : "text-slate-300 hover:text-white"
              }`}
            >
              {t.watchlistPage.calendar.allRecords}
            </button>
          </div>

          <button
            type="button"
            aria-pressed={watchlistOnly}
            onClick={() => setWatchlistOnly((prev) => !prev)}
            data-testid="calendar-filter-watchlist-only"
            className={`cursor-pointer rounded-xl border px-3 py-1.5 text-xs font-semibold transition-colors ${
              watchlistOnly
                ? "border-emerald-500/50 bg-emerald-500/15 text-emerald-300"
                : "border-slate-700 bg-slate-900 text-slate-300 hover:text-white"
            }`}
          >
            {t.watchlistPage.calendar.watchlistOnly}
          </button>

          <div className="relative">
            <Search
              className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-slate-500"
              aria-hidden="true"
            />
            <input
              type="text"
              value={tickerFilter}
              onChange={(e) => setTickerFilter(e.target.value)}
              placeholder={t.watchlistPage.calendar.filterPlaceholder}
              className="h-8 w-36 rounded-xl border border-slate-700/80 bg-slate-950/80 pr-2.5 pl-8 text-xs text-white placeholder-slate-500 focus:border-emerald-400 focus:outline-none"
            />
          </div>
        </div>
      </div>

      {status === "error" ? (
        <div
          role="alert"
          data-testid="calendar-error-state"
          className="mt-5 rounded-xl border border-rose-500/30 bg-slate-950/60 px-5 py-10 text-center"
        >
          <span className="mx-auto inline-flex h-10 w-10 items-center justify-center rounded-xl border border-rose-500/35 bg-rose-500/10 text-rose-400">
            <WifiOff className="h-5 w-5" aria-hidden="true" />
          </span>
          <p className="mt-3 text-sm font-bold text-white">
            {t.watchlistPage.calendar.unavailableTitle}
          </p>
          <p className="mx-auto mt-1 max-w-md text-xs leading-relaxed text-slate-400">
            {t.watchlistPage.calendar.unavailableBody}
          </p>
          <button
            type="button"
            onClick={() => setRetryCounter((n) => n + 1)}
            className="mt-4 inline-flex cursor-pointer items-center gap-1.5 rounded-xl bg-emerald-500 px-3.5 py-2 text-xs font-bold text-slate-950 transition-colors hover:bg-emerald-400"
          >
            <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
            <span>{t.screener.retryLive}</span>
          </button>
        </div>
      ) : status === "loading" ? (
        <div
          aria-busy="true"
          data-testid="calendar-loading-state"
          className="mt-5 space-y-2.5"
        >
          <div className="flex items-center gap-2 text-xs text-slate-400">
            <RefreshCw
              className="h-3.5 w-3.5 animate-spin text-sky-400"
              aria-hidden="true"
            />
            <span>{t.watchlistPage.calendar.loadingBody}</span>
          </div>
          {Array.from({ length: 4 }).map((_, idx) => (
            <div
              key={idx}
              className="grid grid-cols-4 gap-3 rounded-xl border border-slate-800/70 bg-slate-950/60 p-3.5"
            >
              <div className="h-4 animate-pulse rounded bg-slate-800" />
              <div className="h-4 animate-pulse rounded bg-slate-800/80" />
              <div className="h-4 animate-pulse rounded bg-slate-800/80" />
              <div className="h-4 animate-pulse rounded bg-slate-800/70" />
            </div>
          ))}
        </div>
      ) : visibleItems.length === 0 ? (
        <div className="mt-5 rounded-xl border border-dashed border-slate-800 bg-slate-950/50 px-5 py-8 text-center">
          <p className="text-sm font-bold text-white">{t.watchlistPage.calendar.emptyTitle}</p>
          <p className="mt-1 text-xs text-slate-400">{t.watchlistPage.calendar.emptyBody}</p>
        </div>
      ) : (
        <>
          {/* Desktop Table */}
          <div className="mt-5 hidden overflow-x-auto md:block">
            <table className="w-full border-collapse text-left text-xs">
              <thead>
                <tr className="border-b border-slate-800 text-[11px] font-semibold tracking-wider text-slate-400 uppercase">
                  <th className="py-2.5 pr-3">{t.watchlistPage.calendar.columns.ticker}</th>
                  <th className="px-3 py-2.5 text-right">
                    {t.watchlistPage.calendar.columns.dps}
                  </th>
                  <th className="px-3 py-2.5 text-right">
                    {t.watchlistPage.calendar.columns.yield}
                  </th>
                  <th className="px-3 py-2.5">{t.watchlistPage.calendar.columns.cumDate}</th>
                  <th className="px-3 py-2.5">{t.watchlistPage.calendar.columns.exDate}</th>
                  <th className="px-3 py-2.5">
                    {t.watchlistPage.calendar.columns.paymentDate}
                  </th>
                  <th className="px-3 py-2.5 text-right">
                    {t.watchlistPage.calendar.columns.payoutRatio}
                  </th>
                  <th className="px-3 py-2.5 text-right">
                    {t.watchlistPage.calendar.columns.safety}
                  </th>
                  <th className="py-2.5 pl-3 text-right">
                    {t.watchlistPage.calendar.columns.risk}
                  </th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70">
                {visibleItems.map((row) => (
                  <tr key={row.id} className="hover:bg-slate-900/60">
                    <td className="py-3 pr-3">
                      <Link
                        href={`/ticker/${row.ticker}`}
                        className="font-mono text-sm font-bold text-white hover:text-emerald-300"
                      >
                        {row.ticker}
                      </Link>
                      <p className="max-w-[180px] truncate text-[11px] text-slate-400">
                        {row.company_name}
                      </p>
                    </td>
                    <td className="px-3 py-3 text-right font-mono font-bold text-emerald-300 whitespace-nowrap tabular-nums">
                      {formatIdr(row.dividend_per_share, locale)}
                    </td>
                    <td className="px-3 py-3 text-right font-mono text-slate-200 whitespace-nowrap tabular-nums">
                      {formatPercent(row.dividend_yield_pct, locale)}
                    </td>
                    <td className="px-3 py-3 whitespace-nowrap">
                      <div className="flex items-center gap-1.5 font-mono text-white">
                        <span>{formatDate(row.cum_date, locale)}</span>
                        {renderCountdown(row.cum_date)}
                      </div>
                    </td>
                    <td className="px-3 py-3 font-mono text-slate-400 whitespace-nowrap">
                      {formatDate(row.ex_date, locale)}
                    </td>
                    <td className="px-3 py-3 font-mono text-slate-300 whitespace-nowrap">
                      {formatDate(row.payment_date, locale)}
                    </td>
                    <td className="px-3 py-3 text-right font-mono text-slate-300 whitespace-nowrap tabular-nums">
                      {formatPercent(row.payout_ratio_pct, locale, { decimals: 1 })}
                    </td>
                    <td className="px-3 py-3 text-right whitespace-nowrap">
                      <DividendSafetyBadge
                        tier={row.dividend_safety_tier}
                        cutProb={row.dividend_cut_prob}
                      />
                    </td>
                    <td className="py-3 pl-3 text-right whitespace-nowrap">
                      <RiskTierBadge tier={row.risk_tier} />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          {/* Mobile Cards */}
          <div className="mt-4 space-y-3 md:hidden">
            {visibleItems.map((row) => (
              <Link
                key={row.id}
                href={`/ticker/${row.ticker}`}
                className="block rounded-xl border border-slate-800/90 bg-slate-950/60 p-4"
              >
                <div className="flex items-start justify-between gap-2">
                  <div>
                    <div className="flex flex-wrap items-center gap-1.5">
                      <span className="font-mono text-sm font-bold text-white">
                        {row.ticker}
                      </span>
                      {renderCountdown(row.cum_date)}
                      <DividendSafetyBadge
                        tier={row.dividend_safety_tier}
                        cutProb={row.dividend_cut_prob}
                        compact
                      />
                      <RiskTierBadge tier={row.risk_tier} />
                    </div>
                    <p className="mt-1 truncate text-xs text-slate-400">{row.company_name}</p>
                  </div>
                  <div className="text-right font-mono tabular-nums">
                    <p className="text-sm font-bold text-emerald-300">
                      {formatIdr(row.dividend_per_share, locale)}
                    </p>
                    <p className="text-[11px] text-slate-400">
                      {formatPercent(row.dividend_yield_pct, locale)}
                    </p>
                  </div>
                </div>
                <dl className="mt-3 grid grid-cols-3 gap-2 border-t border-slate-800/80 pt-2.5 font-mono text-[11px]">
                  <div>
                    <dt className="text-[10px] text-slate-500">
                      {t.watchlistPage.calendar.columns.cumDate}
                    </dt>
                    <dd className="mt-0.5 text-white">{formatDate(row.cum_date, locale)}</dd>
                  </div>
                  <div>
                    <dt className="text-[10px] text-slate-500">
                      {t.watchlistPage.calendar.columns.paymentDate}
                    </dt>
                    <dd className="mt-0.5 text-slate-300">
                      {formatDate(row.payment_date, locale)}
                    </dd>
                  </div>
                  <div>
                    <dt className="text-[10px] text-slate-500">
                      {t.watchlistPage.calendar.columns.payoutRatio}
                    </dt>
                    <dd className="mt-0.5 text-slate-300">
                      {formatPercent(row.payout_ratio_pct, locale, { decimals: 1 })}
                    </dd>
                  </div>
                </dl>
              </Link>
            ))}
          </div>
        </>
      )}
    </section>
  );
}
