"use client";

import Link from "next/link";
import { useEffect, useMemo, useState } from "react";
import {
  Check,
  Compass,
  Plus,
  RefreshCw,
  Sparkles,
  TrendingDown,
  WifiOff,
} from "lucide-react";

import { RiskTierBadge } from "@/components/screener/RiskTierBadge";
import { DividendSafetyBadge } from "@/components/watchlist/DividendSafetyBadge";
import {
  arthalaApi,
  type ConcentrationTier,
  type PortfolioRecommendationsResponse,
  type RiskProfile,
} from "@/lib/api";
import { formatIdr, formatMultiple, formatNumber, formatPercent } from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";

const RISK_PROFILES: readonly RiskProfile[] = [
  "BALANCED",
  "CONSERVATIVE",
  "INCOME",
  "GROWTH",
];

const SECTOR_BAR_COLORS = [
  "bg-emerald-500",
  "bg-sky-500",
  "bg-violet-500",
  "bg-amber-400",
  "bg-teal-400",
  "bg-rose-400",
];

const CONCENTRATION_BADGE_STYLES: Record<ConcentrationTier, string> = {
  EMPTY: "border-sky-500/35 bg-sky-500/12 text-sky-300",
  WELL_DIVERSIFIED: "border-emerald-500/35 bg-emerald-500/12 text-emerald-300",
  MODERATE: "border-amber-500/35 bg-amber-500/12 text-amber-300",
  HIGH: "border-rose-500/40 bg-rose-500/15 text-rose-300",
};

interface PortfolioRecommenderPanelProps {
  accessToken: string | null;
  watchedTickers: Set<string>;
  canAddToWatchlist: boolean;
  busy?: boolean;
  onAddTicker?: (ticker: string) => void | Promise<void>;
}

export function PortfolioRecommenderPanel({
  accessToken,
  watchedTickers,
  canAddToWatchlist,
  busy = false,
  onAddTicker,
}: PortfolioRecommenderPanelProps) {
  const { locale, t } = useLocale();
  const [riskProfile, setRiskProfile] = useState<RiskProfile>("BALANCED");
  const [data, setData] = useState<PortfolioRecommendationsResponse | null>(null);
  const [status, setStatus] = useState<"loading" | "ready" | "error">("loading");
  const [retryNonce, setRetryNonce] = useState(0);
  const [addingTicker, setAddingTicker] = useState<string | null>(null);

  const sortedWatchedList = useMemo(
    () => Array.from(watchedTickers).sort(),
    [watchedTickers],
  );
  const watchedKey = sortedWatchedList.join(",");

  useEffect(() => {
    const controller = new AbortController();
    let cancelled = false;

    async function loadRecommendations() {
      setStatus("loading");
      try {
        const res = accessToken
          ? await arthalaApi.getWatchlistRecommendations(
              accessToken,
              { risk_profile: riskProfile, limit: 6 },
              { signal: controller.signal },
            )
          : await arthalaApi.getScreenerRecommendations(
              {
                tickers: watchedKey ? watchedKey.split(",") : [],
                risk_profile: riskProfile,
                limit: 6,
              },
              { signal: controller.signal },
            );
        if (!cancelled) {
          setData(res);
          setStatus("ready");
        }
      } catch {
        if (controller.signal.aborted || cancelled) return;
        setData(null);
        setStatus("error");
      }
    }

    void loadRecommendations();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [accessToken, watchedKey, riskProfile, retryNonce]);

  async function handleAdd(ticker: string) {
    if (!onAddTicker || !canAddToWatchlist || busy) return;
    setAddingTicker(ticker);
    try {
      await onAddTicker(ticker);
    } finally {
      setAddingTicker(null);
    }
  }

  const copy = t.watchlistPage.recommender;
  const profile = data?.portfolio_profile ?? null;
  const recommendations = data?.recommendations ?? [];

  return (
    <section
      data-testid="portfolio-recommender-panel"
      className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5 sm:p-6"
    >
      {/* Header + Risk Profile Switcher */}
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="flex items-start gap-3">
          <span className="flex h-10 w-10 shrink-0 items-center justify-center rounded-xl border border-emerald-500/30 bg-emerald-500/12 text-emerald-400">
            <Compass className="h-5 w-5" aria-hidden="true" />
          </span>
          <div>
            <p className="text-[11px] font-semibold tracking-wider text-emerald-400 uppercase">
              {copy.eyebrow}
            </p>
            <h2 className="mt-0.5 text-lg font-bold text-white">{copy.title}</h2>
            <p className="mt-1 max-w-2xl text-xs leading-relaxed text-slate-400">
              {copy.subtitle}
            </p>
          </div>
        </div>

        <div
          role="group"
          aria-label={copy.title}
          className="flex flex-wrap items-center gap-1.5 rounded-xl border border-slate-800 bg-slate-950/80 p-1"
        >
          {RISK_PROFILES.map((mode) => {
            const active = riskProfile === mode;
            return (
              <button
                key={mode}
                type="button"
                data-testid={`risk-profile-btn-${mode.toLowerCase()}`}
                onClick={() => setRiskProfile(mode)}
                className={`cursor-pointer rounded-lg px-2.5 py-1.5 text-xs font-semibold transition-colors ${
                  active
                    ? "bg-emerald-500 text-slate-950"
                    : "text-slate-400 hover:bg-slate-900 hover:text-slate-200"
                }`}
              >
                {copy.profiles[mode]}
              </button>
            );
          })}
        </div>
      </div>

      {/* Loading State */}
      {status === "loading" && !data && (
        <div
          aria-busy="true"
          data-testid="recommender-loading"
          className="mt-5 space-y-4"
        >
          <div className="flex items-center gap-2 text-xs font-semibold text-sky-300">
            <RefreshCw className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
            <span>{copy.loadingBody}</span>
          </div>
          <div className="grid gap-3 sm:grid-cols-3">
            {Array.from({ length: 3 }).map((_, idx) => (
              <div
                key={idx}
                className="h-28 animate-pulse rounded-xl border border-slate-800/80 bg-slate-950/60"
              />
            ))}
          </div>
        </div>
      )}

      {/* Error State (Zero Fake Preview Fallback) */}
      {status === "error" && (
        <div
          role="alert"
          data-testid="recommender-error"
          className="mt-5 rounded-xl border border-rose-500/30 bg-slate-950/70 px-5 py-8 text-center"
        >
          <span className="mx-auto inline-flex h-10 w-10 items-center justify-center rounded-xl border border-rose-500/35 bg-rose-500/10 text-rose-400">
            <WifiOff className="h-5 w-5" aria-hidden="true" />
          </span>
          <h3 className="mt-3 text-sm font-bold text-white">{copy.unavailableTitle}</h3>
          <p className="mx-auto mt-1.5 max-w-md text-xs text-slate-400">
            {copy.unavailableBody}
          </p>
          <button
            type="button"
            onClick={() => setRetryNonce((n) => n + 1)}
            className="mt-4 inline-flex cursor-pointer items-center gap-1.5 rounded-xl bg-emerald-500 px-4 py-2 text-xs font-bold text-slate-950 transition-colors hover:bg-emerald-400"
          >
            <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
            <span>{t.screener.retryLive}</span>
          </button>
        </div>
      )}

      {/* Loaded Portfolio Diagnostics + Ranked Diversifying Candidates */}
      {profile && status !== "error" && (
        <div className="mt-5 space-y-5">
          {/* Concentration & Risk Profile Diagnostics */}
          <div
            data-testid="portfolio-risk-profile"
            className="rounded-xl border border-slate-800/90 bg-slate-950/70 p-4"
          >
            <div className="flex flex-wrap items-center justify-between gap-3">
              <div className="flex flex-wrap items-center gap-2.5">
                <span
                  data-testid={`concentration-tier-${profile.concentration_tier.toLowerCase()}`}
                  className={`inline-flex items-center rounded-full border px-2.5 py-0.5 text-xs font-semibold ${CONCENTRATION_BADGE_STYLES[profile.concentration_tier]}`}
                >
                  {copy.concentration[profile.concentration_tier]}
                </span>
                <span className="text-xs text-slate-400">
                  {profile.watched_count > 0
                    ? copy.metrics.analyzedTickers.replace(
                        "{count}",
                        String(profile.watched_count),
                      )
                    : copy.metrics.coldStartLabel}
                </span>
              </div>

              <div className="flex flex-wrap items-center gap-4 text-xs">
                <div>
                  <span className="text-slate-400">{copy.metrics.diversificationScore}: </span>
                  <span className="font-mono font-bold text-white tabular-nums">
                    {formatNumber(profile.diversification_score, locale, 0)}/100
                  </span>
                </div>
                <div>
                  <span className="text-slate-400">{copy.metrics.hhiIndex}: </span>
                  <span className="font-mono font-bold text-white tabular-nums">
                    {formatNumber(profile.hhi_index, locale, 2)}
                  </span>
                </div>
                {profile.avg_dividend_yield_pct !== null && (
                  <div>
                    <span className="text-slate-400">{copy.metrics.avgYield}: </span>
                    <span className="font-mono font-bold text-emerald-300 tabular-nums">
                      {formatPercent(profile.avg_dividend_yield_pct, locale, { decimals: 1 })}
                    </span>
                  </div>
                )}
                {profile.avg_distress_prob !== null && (
                  <div>
                    <span className="text-slate-400">{copy.metrics.avgDistress}: </span>
                    <span className="font-mono font-bold text-sky-300 tabular-nums">
                      {formatPercent(profile.avg_distress_prob * 100, locale, { decimals: 1 })}
                    </span>
                  </div>
                )}
                {profile.avg_roe_pct !== null && (
                  <div>
                    <span className="text-slate-400">{copy.metrics.avgRoe}: </span>
                    <span className="font-mono font-bold text-slate-200 tabular-nums">
                      {formatPercent(profile.avg_roe_pct, locale, { decimals: 1 })}
                    </span>
                  </div>
                )}
              </div>
            </div>

            {/* Horizontal Stacked Sector Exposure Bar */}
            {profile.sector_breakdown.length > 0 && (
              <div className="mt-3.5">
                <p className="mb-1.5 text-[11px] font-semibold tracking-wide text-slate-400 uppercase">
                  {copy.metrics.sectorExposure}
                </p>
                <div className="flex h-2.5 w-full overflow-hidden rounded-full bg-slate-900">
                  {profile.sector_breakdown.map((slice, idx) => (
                    <div
                      key={slice.sector}
                      style={{ width: `${Math.max(slice.weight_pct, 4)}%` }}
                      title={`${slice.sector}: ${slice.weight_pct}%`}
                      className={`${SECTOR_BAR_COLORS[idx % SECTOR_BAR_COLORS.length]} transition-all`}
                    />
                  ))}
                </div>
                <div className="mt-2 flex flex-wrap gap-2">
                  {profile.sector_breakdown.map((slice, idx) => (
                    <span
                      key={slice.sector}
                      className="inline-flex items-center gap-1.5 rounded-lg border border-slate-800 bg-slate-900/90 px-2 py-0.5 text-[11px] text-slate-300"
                    >
                      <span
                        className={`h-2 w-2 rounded-full ${SECTOR_BAR_COLORS[idx % SECTOR_BAR_COLORS.length]}`}
                        aria-hidden="true"
                      />
                      <span className="font-semibold text-white">{slice.sector}</span>
                      <span className="font-mono text-slate-400 tabular-nums">
                        {formatNumber(slice.weight_pct, locale, 0)}%
                      </span>
                      <span className="font-mono text-[10px] text-slate-500">
                        ({slice.tickers.join(", ")})
                      </span>
                    </span>
                  ))}
                </div>
              </div>
            )}

            {/* Diagnostic Summary */}
            <p className="mt-3 border-t border-slate-800/80 pt-3 text-xs leading-relaxed text-slate-300">
              {locale === "id" ? profile.summary_id : profile.summary_en}
            </p>
          </div>

          {/* Ranked Diversifying IDX Candidates */}
          {recommendations.length === 0 ? (
            <div className="rounded-xl border border-slate-800/80 bg-slate-950/60 px-5 py-8 text-center">
              <p className="text-sm font-semibold text-white">{copy.emptyTitle}</p>
              <p className="mt-1 text-xs text-slate-400">{copy.emptyBody}</p>
            </div>
          ) : (
            <div
              data-testid="recommender-candidates-grid"
              className="grid gap-4 md:grid-cols-2 lg:grid-cols-3"
            >
              {recommendations.map((item) => {
                const isWatched = watchedTickers.has(item.ticker);
                const reasons = locale === "id" ? item.reasons_id : item.reasons_en;
                const isAddingThis = addingTicker === item.ticker;

                return (
                  <article
                    key={item.ticker}
                    data-testid={`recommender-card-${item.ticker}`}
                    className="flex flex-col justify-between rounded-xl border border-slate-800/90 bg-slate-950/75 p-4 transition-colors hover:border-emerald-500/35"
                  >
                    <div>
                      {/* Card Header */}
                      <div className="flex items-start justify-between gap-2">
                        <div className="min-w-0">
                          <div className="flex items-center gap-2">
                            <Link
                              href={`/ticker/${item.ticker}`}
                              className="font-mono text-base font-extrabold text-white transition-colors hover:text-emerald-400"
                            >
                              {item.ticker}
                            </Link>
                            {item.diversifies_sector && (
                              <span className="rounded-full border border-emerald-500/35 bg-emerald-500/12 px-2 py-0.5 text-[10px] font-bold text-emerald-300">
                                {copy.candidate.newSector}
                              </span>
                            )}
                          </div>
                          <p className="mt-0.5 truncate text-xs text-slate-400">
                            {item.company_name}
                          </p>
                          <p className="text-[11px] font-medium text-slate-500">
                            {item.sector ?? "IDX"}
                          </p>
                        </div>

                        <span className="inline-flex shrink-0 items-center gap-1 rounded-full border border-sky-500/35 bg-sky-500/12 px-2.5 py-1 font-mono text-xs font-bold text-sky-300 tabular-nums">
                          <Sparkles className="h-3 w-3" aria-hidden="true" />
                          <span>
                            {copy.candidate.matchScore.replace(
                              "{score}",
                              String(Math.round(item.match_score)),
                            )}
                          </span>
                        </span>
                      </div>

                      {/* Risk, Dividend Safety & HHI Reduction Badges */}
                      <div className="mt-3 flex flex-wrap items-center gap-1.5">
                        <RiskTierBadge tier={item.risk_tier} />
                        {item.dividend_safety_tier && (
                          <DividendSafetyBadge
                            tier={item.dividend_safety_tier}
                            cutProb={item.dividend_cut_prob}
                            compact
                          />
                        )}
                        {item.projected_hhi_delta > 0.005 && (
                          <span className="inline-flex items-center gap-1 rounded-full border border-violet-500/35 bg-violet-500/12 px-2 py-0.5 font-mono text-[11px] font-semibold text-violet-300 tabular-nums">
                            <TrendingDown className="h-3 w-3" aria-hidden="true" />
                            <span>
                              {copy.candidate.hhiReduction.replace(
                                "{delta}",
                                formatNumber(item.projected_hhi_delta, locale, 2),
                              )}
                            </span>
                          </span>
                        )}
                      </div>

                      {/* Valuation & Income Metrics */}
                      <dl className="mt-3 grid grid-cols-4 gap-2 rounded-lg border border-slate-800/80 bg-slate-900/60 px-2.5 py-2 text-[11px]">
                        <div>
                          <dt className="text-slate-500">{copy.candidate.price}</dt>
                          <dd className="mt-0.5 font-mono font-semibold text-white tabular-nums">
                            {formatIdr(item.close_price, locale)}
                          </dd>
                        </div>
                        <div>
                          <dt className="text-slate-500">{copy.candidate.yield}</dt>
                          <dd className="mt-0.5 font-mono font-semibold text-emerald-300 tabular-nums">
                            {formatPercent(item.dividend_yield_pct, locale, { decimals: 1 })}
                          </dd>
                        </div>
                        <div>
                          <dt className="text-slate-500">{copy.candidate.per}</dt>
                          <dd className="mt-0.5 font-mono font-semibold text-slate-200 tabular-nums">
                            {formatMultiple(item.per_ttm, locale)}
                          </dd>
                        </div>
                        <div>
                          <dt className="text-slate-500">{copy.candidate.pbv}</dt>
                          <dd className="mt-0.5 font-mono font-semibold text-slate-200 tabular-nums">
                            {formatMultiple(item.pbv, locale)}
                          </dd>
                        </div>
                      </dl>

                      {/* Bilingual Explainability Bullets */}
                      <ul className="mt-3 space-y-1 text-[11px] leading-relaxed text-slate-300">
                        {reasons.slice(0, 3).map((reason, idx) => (
                          <li key={idx} className="flex items-start gap-1.5">
                            <span
                              className="mt-1.5 h-1 w-1 shrink-0 rounded-full bg-emerald-400"
                              aria-hidden="true"
                            />
                            <span>{reason}</span>
                          </li>
                        ))}
                      </ul>
                    </div>

                    {/* Footer Action */}
                    <div className="mt-4 flex items-center justify-between gap-2 border-t border-slate-800/80 pt-3">
                      <span className="font-mono text-[10px] text-slate-500 tabular-nums">
                        {copy.candidate.cosineLabel.replace(
                          "{score}",
                          formatNumber(item.cosine_similarity, locale, 2),
                        )}
                      </span>

                      {isWatched ? (
                        <span className="inline-flex items-center gap-1 rounded-lg border border-emerald-500/30 bg-emerald-500/10 px-2.5 py-1 text-[11px] font-semibold text-emerald-300">
                          <Check className="h-3 w-3" aria-hidden="true" />
                          <span>{copy.candidate.inWatchlist}</span>
                        </span>
                      ) : canAddToWatchlist && onAddTicker ? (
                        <button
                          type="button"
                          disabled={busy || isAddingThis}
                          data-testid={`recommender-add-${item.ticker}`}
                          onClick={() => void handleAdd(item.ticker)}
                          className="inline-flex cursor-pointer items-center gap-1 rounded-lg bg-emerald-500 px-2.5 py-1 text-[11px] font-bold text-slate-950 transition-colors hover:bg-emerald-400 disabled:cursor-not-allowed disabled:opacity-50"
                        >
                          <Plus className="h-3 w-3" aria-hidden="true" />
                          <span>{copy.candidate.addToWatchlist}</span>
                        </button>
                      ) : (
                        <span className="text-[11px] text-slate-500">
                          {copy.candidate.signInToSave}
                        </span>
                      )}
                    </div>
                  </article>
                );
              })}
            </div>
          )}
        </div>
      )}
    </section>
  );
}
