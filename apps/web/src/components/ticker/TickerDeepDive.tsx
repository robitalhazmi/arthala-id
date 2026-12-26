"use client";

import { useEffect, useState } from "react";
import Link from "next/link";
import {
  ArrowLeft,
  Building2,
  RefreshCw,
  SearchX,
  Star,
  WifiOff,
} from "lucide-react";

import { RiskTierBadge } from "@/components/screener/RiskTierBadge";
import { DividendHistoryCard } from "@/components/ticker/DividendHistoryCard";
import { ForensicIndicatorsGrid } from "@/components/ticker/ForensicIndicatorsGrid";
import { LightweightPriceChart } from "@/components/ticker/LightweightPriceChart";
import { QuarterlyFundamentalsPanel } from "@/components/ticker/QuarterlyFundamentalsPanel";
import { ShapExplainabilityPanel } from "@/components/ticker/ShapExplainabilityPanel";
import { arthalaApi, ArthalaApiError, type TickerDetailResponse } from "@/lib/api";
import {
  formatDate,
  formatIdr,
  formatIdrCompact,
  formatMultiple,
  formatNumber,
  formatPercent,
  normalizeTicker,
} from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";
import { sortFinancialsChronological } from "@/lib/ticker/forensic";
import {
  canAddTickerToWatchlist,
  createWatchlistItemFromTickerDetail,
} from "@/lib/watchlist/session";
import {
  setLocalWatchlistItems,
  useLocalWatchlist,
  useWebSession,
} from "@/lib/watchlist/useWatchlistStore";

type TickerFetchState = "loading" | "ready" | "not_found" | "error";

export function TickerDeepDive({ symbol }: { symbol: string }) {
  const { locale, t } = useLocale();
  const normalized = normalizeTicker(symbol) || "BBCA";
  const session = useWebSession();
  const localWatchlist = useLocalWatchlist();
  const isWatched = localWatchlist.some((item) => item.ticker === normalized);
  const [retryTick, setRetryTick] = useState(0);
  const [data, setData] = useState<TickerDetailResponse | null>(null);
  const [status, setStatus] = useState<TickerFetchState>("loading");

  useEffect(() => {
    const controller = new AbortController();
    let cancelled = false;

    async function loadTicker() {
      setStatus("loading");
      setData(null);
      try {
        const live = await arthalaApi.getTickerDetail(
          normalized,
          { price_days: 260, quarters: 12 },
          { signal: controller.signal },
        );
        if (!cancelled) {
          setData(live);
          setStatus("ready");
        }
      } catch (err) {
        if (controller.signal.aborted || cancelled) return;
        setData(null);
        if (err instanceof ArthalaApiError && err.status === 404) {
          setStatus("not_found");
        } else {
          setStatus("error");
        }
      }
    }

    void loadTicker();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [normalized, retryTick]);

  function handleToggleTickerWatchlist() {
    if (isWatched) {
      setLocalWatchlistItems(
        localWatchlist.filter((item) => item.ticker !== normalized),
      );
      return;
    }
    if (!data) return;
    const tier = session?.planTier ?? "FREE";
    const check = canAddTickerToWatchlist(localWatchlist, normalized, tier);
    if (!check.allowed || check.reason === "duplicate") return;
    const created = createWatchlistItemFromTickerDetail(data);
    setLocalWatchlistItems(
      [...localWatchlist, created].sort((a, b) => a.ticker.localeCompare(b.ticker)),
    );
  }

  const topBar = (
    <div className="flex flex-wrap items-center justify-between gap-3">
      <Link
        href="/"
        className="inline-flex items-center gap-1.5 text-xs font-semibold text-slate-400 transition-colors hover:text-emerald-300"
      >
        <ArrowLeft className="h-3.5 w-3.5" aria-hidden="true" />
        <span>{t.tickerPage.backToScreener}</span>
      </Link>

      <div className="flex flex-wrap items-center gap-2 text-xs">
        <span className="text-slate-500">{t.tickerPage.quickCompareLabel}:</span>
        <Link
          href="/ticker/BBCA"
          className={`rounded-lg border px-2.5 py-1 font-mono font-semibold transition-colors ${
            normalized === "BBCA"
              ? "border-emerald-500/50 bg-emerald-500/15 text-emerald-300"
              : "border-slate-700 bg-slate-900 text-slate-300 hover:border-emerald-500/40"
          }`}
        >
          {t.tickerPage.compareSafe}
        </Link>
        <Link
          href="/ticker/WSKT"
          className={`rounded-lg border px-2.5 py-1 font-mono font-semibold transition-colors ${
            normalized === "WSKT"
              ? "border-rose-500/50 bg-rose-500/15 text-rose-300"
              : "border-slate-700 bg-slate-900 text-slate-300 hover:border-rose-500/40"
          }`}
        >
          {t.tickerPage.compareRisk}
        </Link>
      </div>
    </div>
  );

  if (status === "not_found") {
    return (
      <div className="mx-auto max-w-7xl space-y-6 px-4 py-8 sm:px-6 lg:px-8">
        {topBar}
        <section
          data-testid="ticker-not-found-state"
          className="rounded-2xl border border-slate-800 bg-[#0c1424] px-6 py-16 text-center"
        >
          <span className="mx-auto inline-flex h-12 w-12 items-center justify-center rounded-xl border border-slate-700 bg-slate-900 text-slate-300">
            <SearchX className="h-6 w-6" aria-hidden="true" />
          </span>
          <p className="mt-4 font-mono text-xs font-semibold text-slate-400">
            {normalized}.JK
          </p>
          <h1 className="mt-1 text-xl font-extrabold text-white">
            {t.tickerPage.notFoundTitle}
          </h1>
          <p className="mx-auto mt-2 max-w-md text-sm text-slate-400">
            {t.tickerPage.notFoundBody}
          </p>
          <Link
            href="/"
            className="mt-6 inline-flex items-center gap-2 rounded-xl bg-emerald-500 px-4 py-2.5 text-xs font-bold text-slate-950 transition-colors hover:bg-emerald-400"
          >
            <ArrowLeft className="h-3.5 w-3.5" aria-hidden="true" />
            <span>{t.tickerPage.backToScreener}</span>
          </Link>
        </section>
      </div>
    );
  }

  if (status === "error") {
    return (
      <div className="mx-auto max-w-7xl space-y-6 px-4 py-8 sm:px-6 lg:px-8">
        {topBar}
        <section
          role="alert"
          data-testid="ticker-error-state"
          className="rounded-2xl border border-rose-500/30 bg-[#0c1424] px-6 py-16 text-center"
        >
          <span className="mx-auto inline-flex h-12 w-12 items-center justify-center rounded-xl border border-rose-500/35 bg-rose-500/10 text-rose-400">
            <WifiOff className="h-6 w-6" aria-hidden="true" />
          </span>
          <h1 className="mt-4 text-xl font-extrabold text-white">
            {t.tickerPage.unavailableTitle.replace("{ticker}", normalized)}
          </h1>
          <p className="mx-auto mt-2 max-w-lg text-sm leading-relaxed text-slate-400">
            {t.tickerPage.unavailableBody}
          </p>
          <div className="mt-6 flex flex-wrap items-center justify-center gap-3">
            <button
              type="button"
              onClick={() => setRetryTick((n) => n + 1)}
              className="inline-flex cursor-pointer items-center gap-1.5 rounded-xl bg-emerald-500 px-4 py-2.5 text-xs font-bold text-slate-950 transition-colors hover:bg-emerald-400"
            >
              <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
              <span>{t.screener.retryLive}</span>
            </button>
            <Link
              href="/"
              className="inline-flex items-center gap-1.5 rounded-xl border border-slate-700 bg-slate-900 px-4 py-2.5 text-xs font-semibold text-slate-200 transition-colors hover:border-slate-500"
            >
              <ArrowLeft className="h-3.5 w-3.5" aria-hidden="true" />
              <span>{t.tickerPage.backToScreener}</span>
            </Link>
          </div>
        </section>
      </div>
    );
  }

  if (status === "loading" || data === null) {
    return (
      <div
        aria-busy="true"
        data-testid="ticker-loading-state"
        className="mx-auto max-w-7xl space-y-6 px-4 py-8 sm:px-6 lg:px-8"
      >
        {topBar}

        <header className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5 sm:p-6">
          <div className="flex flex-wrap items-center justify-between gap-4">
            <div className="space-y-2.5">
              <div className="flex items-center gap-2 text-xs font-semibold text-sky-300">
                <RefreshCw className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
                <span>{t.tickerPage.loadingTitle.replace("{ticker}", normalized)}</span>
              </div>
              <p className="text-xs text-slate-400">{t.tickerPage.loadingBody}</p>
              <div className="h-7 w-44 animate-pulse rounded-lg bg-slate-800" />
            </div>
            <div className="space-y-2 text-right">
              <div className="h-8 w-32 animate-pulse rounded-lg bg-slate-800" />
              <div className="ml-auto h-4 w-20 animate-pulse rounded bg-slate-800/80" />
            </div>
          </div>

          <div className="mt-5 grid grid-cols-3 gap-2.5 border-t border-slate-800/80 pt-4 sm:grid-cols-5 lg:grid-cols-9">
            {Array.from({ length: 9 }).map((_, idx) => (
              <div
                key={idx}
                className="rounded-xl border border-slate-800/70 bg-slate-950/60 px-3 py-2.5"
              >
                <div className="h-3 w-12 animate-pulse rounded bg-slate-800/80" />
                <div className="mt-2 h-4 w-16 animate-pulse rounded bg-slate-800" />
              </div>
            ))}
          </div>
        </header>

        <div className="grid items-start gap-6 lg:grid-cols-12">
          <div className="h-[360px] animate-pulse rounded-2xl border border-slate-800 bg-[#0c1424] lg:col-span-7" />
          <div className="h-[360px] animate-pulse rounded-2xl border border-slate-800 bg-[#0c1424] lg:col-span-5" />
        </div>
      </div>
    );
  }

  const { profile, latest } = data;
  const orderedFinancials = sortFinancialsChronological(data.quarterly_financials);
  const latestQuarter = orderedFinancials[orderedFinancials.length - 1] ?? null;

  const dailyChange = latest?.daily_change_pct ?? null;
  const changeClass =
    dailyChange === null
      ? "text-slate-400"
      : dailyChange > 0
        ? "text-emerald-400"
        : dailyChange < 0
          ? "text-rose-400"
          : "text-slate-400";

  const metricItems = [
    {
      label: t.tickerPage.metricsStrip.marketCap,
      value: formatIdrCompact(latest?.market_cap_idr, locale),
    },
    {
      label: t.tickerPage.metricsStrip.per,
      value: formatMultiple(latest?.per_ttm, locale),
    },
    {
      label: t.tickerPage.metricsStrip.pbv,
      value: formatMultiple(latest?.pbv, locale),
    },
    {
      label: t.tickerPage.metricsStrip.roe,
      value: formatPercent(latest?.roe_pct, locale, { decimals: 1 }),
    },
    {
      label: t.tickerPage.metricsStrip.der,
      value: formatMultiple(latest?.der, locale),
    },
    {
      label: t.tickerPage.metricsStrip.dividendYield,
      value: formatPercent(latest?.dividend_yield_pct, locale),
    },
    {
      label: t.tickerPage.metricsStrip.ttmEps,
      value: formatNumber(latest?.ttm_eps, locale, 1),
    },
    {
      label: t.tickerPage.metricsStrip.revGrowth,
      value: formatPercent(latest?.rev_growth_yoy_pct, locale, {
        signed: true,
        decimals: 1,
      }),
    },
    {
      label: t.tickerPage.metricsStrip.netIncGrowth,
      value: formatPercent(latest?.net_inc_growth_yoy_pct, locale, {
        signed: true,
        decimals: 1,
      }),
    },
  ];

  return (
    <div className="mx-auto max-w-7xl space-y-6 px-4 py-8 sm:px-6 lg:px-8">
      {topBar}

      {/* Issuer Hero Header */}
      <header className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5 sm:p-6">
        <div className="flex flex-wrap items-start justify-between gap-4">
          <div className="min-w-0">
            <div className="flex flex-wrap items-center gap-2">
              <h1 className="font-mono text-2xl font-extrabold text-white sm:text-3xl">
                {profile.ticker}.JK
              </h1>
              <RiskTierBadge tier={latest?.risk_tier ?? null} />
              {profile.is_banking_sector && (
                <span className="inline-flex items-center gap-1 rounded-full border border-sky-500/35 bg-sky-500/12 px-2.5 py-0.5 text-xs font-semibold text-sky-300">
                  <Building2 className="h-3 w-3" aria-hidden="true" />
                  <span>{t.tickerPage.bankingAdjustedBadge}</span>
                </span>
              )}
              {profile.special_notations.length > 0 && (
                <span className="rounded-full border border-rose-500/40 bg-rose-500/15 px-2.5 py-0.5 font-mono text-xs font-bold text-rose-300">
                  {t.tickerPage.notationsLabel}: {profile.special_notations.join(", ")}
                </span>
              )}
            </div>

            <p className="mt-1.5 text-base font-semibold text-slate-200">
              {profile.company_name}
            </p>

            <div className="mt-1.5 flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-slate-400">
              {profile.sector && <span>{profile.sector}</span>}
              {profile.sub_sector && <span>• {profile.sub_sector}</span>}
              {profile.listing_board && (
                <span>
                  • {t.tickerPage.boardLabel}: {profile.listing_board}
                </span>
              )}
              {latest?.as_of_date && (
                <span className="font-mono">
                  • {t.screener.asOfLabel}: {formatDate(latest.as_of_date, locale)}
                </span>
              )}
            </div>
          </div>

          <div className="flex flex-col items-start gap-2 sm:items-end">
            <div className="text-left font-mono tabular-nums sm:text-right">
              <p className="text-2xl font-extrabold text-white sm:text-3xl">
                {formatIdr(latest?.close_price, locale)}
              </p>
              <p className={`mt-0.5 text-sm font-bold ${changeClass}`}>
                {formatPercent(dailyChange, locale, { signed: true })}
              </p>
            </div>
            <button
              type="button"
              onClick={handleToggleTickerWatchlist}
              aria-pressed={isWatched}
              data-testid="ticker-watchlist-toggle"
              className={`inline-flex cursor-pointer items-center gap-1.5 rounded-xl border px-3 py-1.5 text-xs font-semibold transition-colors ${
                isWatched
                  ? "border-emerald-500/45 bg-emerald-500/15 text-emerald-300"
                  : "border-slate-700 bg-slate-900 text-slate-200 hover:border-emerald-500/40 hover:text-emerald-300"
              }`}
            >
              <Star
                className={`h-3.5 w-3.5 ${isWatched ? "fill-emerald-400 text-emerald-400" : ""}`}
                aria-hidden="true"
              />
              <span>
                {isWatched ? t.tickerPage.inWatchlist : t.tickerPage.addToWatchlist}
              </span>
            </button>
          </div>
        </div>

        {/* Key Valuation & Growth Metrics Strip */}
        <dl className="mt-5 grid grid-cols-3 gap-2.5 border-t border-slate-800/80 pt-4 sm:grid-cols-5 lg:grid-cols-9">
          {metricItems.map((m) => (
            <div
              key={m.label}
              className="rounded-xl border border-slate-800/70 bg-slate-950/60 px-3 py-2.5"
            >
              <dt className="truncate text-[10px] font-semibold tracking-wide text-slate-400 uppercase">
                {m.label}
              </dt>
              <dd className="mt-1 font-mono text-xs font-bold text-white tabular-nums sm:text-sm">
                {m.value}
              </dd>
            </div>
          ))}
        </dl>
      </header>

      {/* Main Analytics Grid: Lightweight Chart (Left 7/12) + Top-3 SHAP Panel (Right 5/12) */}
      <div className="grid items-start gap-6 lg:grid-cols-12">
        <div className="min-w-0 lg:col-span-7">
          <LightweightPriceChart ticker={profile.ticker} series={data.price_series} />
        </div>
        <div className="min-w-0 lg:col-span-5">
          <ShapExplainabilityPanel
            key={profile.ticker}
            ticker={profile.ticker}
            distressProb={latest?.distress_prob ?? null}
            riskTier={latest?.risk_tier ?? null}
            modelVersion={latest?.model_version ?? null}
            shapEn={data.shap_top3_en}
            shapId={data.shap_top3_id}
          />
        </div>
      </div>

      {/* Forensic Indicators: Altman Z, Beneish M, Accruals Quality */}
      <ForensicIndicatorsGrid
        latest={latest}
        latestQuarter={latestQuarter}
        isBankingSector={profile.is_banking_sector}
      />

      {/* Quarterly Fundamentals Charts & Table */}
      <QuarterlyFundamentalsPanel financials={data.quarterly_financials} />

      {/* Historical Dividends */}
      <DividendHistoryCard dividends={data.dividends} />
    </div>
  );
}
