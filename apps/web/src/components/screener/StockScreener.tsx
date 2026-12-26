"use client";

import { useEffect, useMemo, useState } from "react";
import {
  ArrowDownUp,
  ChevronLeft,
  ChevronRight,
  RefreshCw,
  RotateCcw,
  SlidersHorizontal,
  Sparkles,
  WifiOff,
} from "lucide-react";

import { ScreenerFilterSidebar } from "@/components/screener/ScreenerFilterSidebar";
import { ScreenerMobileCards } from "@/components/screener/ScreenerMobileCards";
import { ScreenerTable } from "@/components/screener/ScreenerTable";
import {
  arthalaApi,
  type ScreenerResponse,
  type ScreenerSortKey,
} from "@/lib/api";
import { formatDate } from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";
import {
  applyScreenerPreset,
  countActiveFilters,
  DEFAULT_SCREENER_FILTERS,
  toScreenerQueryParams,
  type ScreenerFilterState,
  type ScreenerPresetId,
} from "@/lib/screener/query";

const MOBILE_SORT_OPTIONS: readonly ScreenerSortKey[] = [
  "market_cap_idr",
  "dividend_yield_pct",
  "per_ttm",
  "pbv",
  "roe_pct",
  "der",
  "altman_z_score",
  "distress_prob",
  "close_price",
  "ticker",
];

const PAGE_SIZES = [10, 25, 50] as const;

const PRESET_IDS: readonly ScreenerPresetId[] = [
  "valueDividend",
  "qualityBlueChip",
  "forensicWatch",
];

export function StockScreener() {
  const { locale, t } = useLocale();
  const [filters, setFilters] = useState<ScreenerFilterState>(DEFAULT_SCREENER_FILTERS);
  const [debouncedQuery, setDebouncedQuery] = useState(filters.q);
  const [mobileFiltersOpen, setMobileFiltersOpen] = useState(false);
  const [retryCounter, setRetryCounter] = useState(0);

  const [data, setData] = useState<ScreenerResponse | null>(null);
  const [knownSectors, setKnownSectors] = useState<string[]>([]);
  const [status, setStatus] = useState<"loading" | "ready" | "error">("loading");
  const [isFetching, setIsFetching] = useState(true);

  // Debounce free-text search to avoid spamming GET /v1/screener on every keystroke.
  useEffect(() => {
    const timer = setTimeout(() => {
      setDebouncedQuery(filters.q);
    }, 200);
    return () => clearTimeout(timer);
  }, [filters.q]);

  const queryParams = useMemo(
    () => toScreenerQueryParams({ ...filters, q: debouncedQuery }),
    [filters, debouncedQuery],
  );

  useEffect(() => {
    const controller = new AbortController();
    let cancelled = false;

    async function fetchScreener() {
      setIsFetching(true);
      setStatus((prev) => (prev === "error" ? "loading" : prev));
      try {
        const live = await arthalaApi.getScreener(queryParams, {
          signal: controller.signal,
        });
        if (!cancelled) {
          setData(live);
          if (live.sectors.length > 0) {
            setKnownSectors(live.sectors);
          }
          setStatus("ready");
        }
      } catch {
        if (controller.signal.aborted || cancelled) return;
        setData(null);
        setStatus("error");
      } finally {
        if (!cancelled) {
          setIsFetching(false);
        }
      }
    }

    void fetchScreener();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [queryParams, retryCounter]);

  const activeCount = useMemo(() => countActiveFilters(filters), [filters]);
  const sectors = data?.sectors.length ? data.sectors : knownSectors;

  function updateFilters(patch: Partial<ScreenerFilterState>) {
    setFilters((prev) => ({
      ...prev,
      ...patch,
      page: patch.page ?? 1,
    }));
  }

  function handleReset() {
    setFilters(DEFAULT_SCREENER_FILTERS);
    setDebouncedQuery("");
  }

  function handlePreset(presetId: ScreenerPresetId) {
    const next = applyScreenerPreset(presetId, filters.pageSize);
    setFilters(next);
    setDebouncedQuery("");
  }

  function handleSort(column: ScreenerSortKey) {
    setFilters((prev) => {
      const sameColumn = prev.sortBy === column;
      const nextDir = sameColumn
        ? prev.sortDir === "desc"
          ? "asc"
          : "desc"
        : column === "ticker" || column === "per_ttm" || column === "pbv" || column === "der"
          ? "asc"
          : "desc";
      return {
        ...prev,
        sortBy: column,
        sortDir: nextDir,
        page: 1,
      };
    });
  }

  const startIdx = !data || data.total === 0 ? 0 : (data.page - 1) * data.page_size + 1;
  const endIdx = data ? Math.min(data.total, data.page * data.page_size) : 0;
  const summaryText = data
    ? t.screener.resultsSummary
        .replace("{start}", String(startIdx))
        .replace("{end}", String(endIdx))
        .replace("{total}", String(data.total))
    : status === "error"
      ? t.screener.unavailableBadge
      : t.screener.loadingTitle;
  const pageIndicatorText = data
    ? t.screener.pageIndicator
        .replace("{page}", String(data.page))
        .replace("{totalPages}", String(Math.max(1, data.total_pages)))
    : "";

  return (
    <section
      id="screener"
      aria-label={t.screener.title}
      className="mx-auto max-w-7xl px-4 pb-16 sm:px-6 lg:px-8"
    >
      {/* Top Header + Strategy Presets */}
      <div className="flex flex-wrap items-end justify-between gap-4 border-b border-slate-800/80 pb-5">
        <div>
          <div className="flex flex-wrap items-center gap-2.5">
            <h2 className="text-2xl font-extrabold tracking-tight text-white">
              {t.screener.title}
            </h2>
            <span
              data-testid="screener-source-badge"
              className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-semibold ${
                status === "ready"
                  ? "border-emerald-500/35 bg-emerald-500/12 text-emerald-300"
                  : status === "loading"
                    ? "border-sky-500/35 bg-sky-500/12 text-sky-300"
                    : "border-rose-500/35 bg-rose-500/12 text-rose-300"
              }`}
            >
              <span
                className={`h-1.5 w-1.5 rounded-full ${
                  status === "ready"
                    ? "bg-emerald-400"
                    : status === "loading"
                      ? "animate-pulse bg-sky-400"
                      : "bg-rose-400"
                }`}
              />
              <span>
                {status === "ready"
                  ? t.screener.liveSourceBadge
                  : status === "loading"
                    ? t.common.loading
                    : t.screener.unavailableBadge}
              </span>
            </span>
          </div>
          <p className="mt-1.5 text-sm text-slate-400">{t.screener.subtitle}</p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <span className="inline-flex items-center gap-1 text-xs font-semibold text-slate-400">
            <Sparkles className="h-3.5 w-3.5 text-emerald-400" aria-hidden="true" />
            <span>{t.screener.presetsLabel}:</span>
          </span>
          {PRESET_IDS.map((presetId) => (
            <button
              key={presetId}
              type="button"
              onClick={() => handlePreset(presetId)}
              data-testid={`preset-${presetId}`}
              className="cursor-pointer rounded-lg border border-slate-700/80 bg-slate-900/90 px-2.5 py-1.5 text-xs font-semibold text-slate-200 transition-colors hover:border-emerald-500/50 hover:text-emerald-300"
            >
              {t.screener.presets[presetId]}
            </button>
          ))}
        </div>
      </div>

      {/* Mobile Controls Bar */}
      <div className="mt-5 flex flex-wrap items-center gap-2 lg:hidden">
        <button
          type="button"
          onClick={() => setMobileFiltersOpen((prev) => !prev)}
          aria-expanded={mobileFiltersOpen}
          data-testid="mobile-filters-toggle"
          className="inline-flex cursor-pointer items-center gap-2 rounded-xl border border-slate-700 bg-slate-900 px-3.5 py-2 text-xs font-semibold text-white transition-colors hover:border-emerald-500/50"
        >
          <SlidersHorizontal className="h-3.5 w-3.5 text-emerald-400" aria-hidden="true" />
          <span>{t.screener.mobileFiltersButton}</span>
          {activeCount > 0 && (
            <span className="inline-flex h-5 min-w-5 items-center justify-center rounded-full bg-emerald-500/20 px-1.5 font-mono text-[11px] font-bold text-emerald-300">
              {activeCount}
            </span>
          )}
        </button>

        <div className="flex flex-1 items-center gap-1.5">
          <label htmlFor="mobile-sort-select" className="sr-only">
            {t.screener.sortLabel}
          </label>
          <select
            id="mobile-sort-select"
            value={filters.sortBy}
            onChange={(e) =>
              updateFilters({ sortBy: e.target.value as ScreenerSortKey })
            }
            className="h-9 flex-1 rounded-xl border border-slate-700 bg-slate-900 px-3 text-xs font-semibold text-slate-200 focus:border-emerald-400 focus:outline-none"
          >
            {MOBILE_SORT_OPTIONS.map((key) => {
              const colLabel =
                t.screener.columns[key as keyof typeof t.screener.columns] ?? key;
              return (
                <option key={key} value={key}>
                  {t.screener.sortLabel}: {colLabel}
                </option>
              );
            })}
          </select>
          <button
            type="button"
            onClick={() =>
              updateFilters({
                sortDir: filters.sortDir === "desc" ? "asc" : "desc",
              })
            }
            aria-label={
              filters.sortDir === "desc" ? t.screener.sortDesc : t.screener.sortAsc
            }
            className="inline-flex h-9 w-9 shrink-0 cursor-pointer items-center justify-center rounded-xl border border-slate-700 bg-slate-900 text-slate-200 hover:border-emerald-500/40"
          >
            <ArrowDownUp className="h-4 w-4" aria-hidden="true" />
          </button>
        </div>
      </div>

      {/* Collapsible Mobile Filter Panel */}
      {mobileFiltersOpen && (
        <div className="mt-4 lg:hidden">
          <ScreenerFilterSidebar
            filters={filters}
            sectors={sectors}
            activeCount={activeCount}
            onChange={updateFilters}
            onReset={handleReset}
            onCloseMobile={() => setMobileFiltersOpen(false)}
          />
        </div>
      )}

      {/* Main Layout: Desktop Filter Sidebar + Results Table / Mobile Cards */}
      <div className="mt-6 grid items-start gap-5 lg:grid-cols-[260px_minmax(0,1fr)]">
        <aside className="hidden lg:sticky lg:top-20 lg:block">
          <ScreenerFilterSidebar
            filters={filters}
            sectors={sectors}
            activeCount={activeCount}
            onChange={updateFilters}
            onReset={handleReset}
          />
        </aside>

        <div className="min-w-0">
          {/* Result Summary Strip */}
          <div className="mb-3 flex flex-wrap items-center justify-between gap-2 text-xs text-slate-400">
            <div className="flex items-center gap-2">
              <span className="font-medium text-slate-200">{summaryText}</span>
              {isFetching && (
                <RefreshCw
                  className="h-3.5 w-3.5 animate-spin text-emerald-400"
                  aria-hidden="true"
                />
              )}
            </div>
            <div className="flex flex-wrap items-center gap-3">
              {data?.as_of_date && (
                <span className="font-mono text-[11px] text-slate-400">
                  {t.screener.asOfLabel}: {formatDate(data.as_of_date, locale)}
                </span>
              )}
              <label className="inline-flex items-center gap-1.5">
                <span>{t.screener.pageSizeLabel}:</span>
                <select
                  value={filters.pageSize}
                  onChange={(e) =>
                    updateFilters({ pageSize: Number(e.target.value), page: 1 })
                  }
                  className="rounded-md border border-slate-700 bg-slate-900 px-2 py-1 font-mono text-xs text-slate-200 focus:border-emerald-400 focus:outline-none"
                >
                  {PAGE_SIZES.map((size) => (
                    <option key={size} value={size}>
                      {size}
                    </option>
                  ))}
                </select>
              </label>
            </div>
          </div>

          {/* Loading Skeleton / Error State / Live Results */}
          {status === "error" ? (
            <div
              role="alert"
              data-testid="screener-error-state"
              className="rounded-2xl border border-rose-500/30 bg-[#0c1424] px-6 py-12 text-center"
            >
              <span className="mx-auto inline-flex h-11 w-11 items-center justify-center rounded-xl border border-rose-500/35 bg-rose-500/10 text-rose-400">
                <WifiOff className="h-5 w-5" aria-hidden="true" />
              </span>
              <h3 className="mt-4 text-base font-bold text-white">
                {t.screener.unavailableTitle}
              </h3>
              <p className="mx-auto mt-2 max-w-md text-sm leading-relaxed text-slate-400">
                {t.screener.unavailableBody}
              </p>
              <button
                type="button"
                onClick={() => setRetryCounter((n) => n + 1)}
                className="mt-5 inline-flex cursor-pointer items-center gap-1.5 rounded-xl bg-emerald-500 px-4 py-2 text-xs font-bold text-slate-950 transition-colors hover:bg-emerald-400"
              >
                <RefreshCw
                  className={`h-3.5 w-3.5 ${isFetching ? "animate-spin" : ""}`}
                  aria-hidden="true"
                />
                <span>{t.screener.retryLive}</span>
              </button>
            </div>
          ) : data === null ? (
            <div
              aria-busy="true"
              data-testid="screener-loading-state"
              className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5"
            >
              <div className="mb-4 flex items-center gap-2 text-xs text-slate-400">
                <RefreshCw
                  className="h-3.5 w-3.5 animate-spin text-sky-400"
                  aria-hidden="true"
                />
                <span>{t.screener.loadingBody}</span>
              </div>
              <div className="space-y-3">
                {Array.from({ length: 6 }).map((_, idx) => (
                  <div
                    key={idx}
                    className="grid grid-cols-4 gap-3 rounded-xl border border-slate-800/70 bg-slate-950/60 p-3.5 sm:grid-cols-6"
                  >
                    <div className="col-span-2 h-4 animate-pulse rounded bg-slate-800" />
                    <div className="h-4 animate-pulse rounded bg-slate-800/80" />
                    <div className="h-4 animate-pulse rounded bg-slate-800/80" />
                    <div className="hidden h-4 animate-pulse rounded bg-slate-800/70 sm:block" />
                    <div className="hidden h-4 animate-pulse rounded bg-slate-800/70 sm:block" />
                  </div>
                ))}
              </div>
            </div>
          ) : data.items.length === 0 ? (
            <div className="rounded-2xl border border-dashed border-slate-700 bg-[#0c1424] px-6 py-12 text-center">
              <h3 className="text-base font-bold text-white">
                {t.screener.noResultsTitle}
              </h3>
              <p className="mx-auto mt-2 max-w-md text-sm text-slate-400">
                {t.screener.noResultsBody}
              </p>
              <button
                type="button"
                onClick={handleReset}
                className="mt-5 inline-flex cursor-pointer items-center gap-1.5 rounded-xl bg-emerald-500 px-4 py-2 text-xs font-bold text-slate-950 transition-colors hover:bg-emerald-400"
              >
                <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
                <span>{t.screener.resetFilters}</span>
              </button>
            </div>
          ) : (
            <div className={isFetching ? "opacity-65 transition-opacity" : "transition-opacity"}>
              <ScreenerTable
                items={data.items}
                sortBy={filters.sortBy}
                sortDir={filters.sortDir}
                onSort={handleSort}
              />
              <ScreenerMobileCards items={data.items} />
            </div>
          )}

          {/* Pagination Footer */}
          {data !== null && data.total > 0 && (
            <div className="mt-4 flex flex-wrap items-center justify-between gap-3 rounded-xl border border-slate-800/90 bg-[#0c1424]/80 px-4 py-3 text-xs">
              <span className="font-mono text-slate-400">{pageIndicatorText}</span>
              <div className="flex items-center gap-2">
                <button
                  type="button"
                  disabled={data.page <= 1 || isFetching}
                  onClick={() => updateFilters({ page: Math.max(1, data.page - 1) })}
                  className="inline-flex cursor-pointer items-center gap-1 rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 font-semibold text-slate-200 transition-colors hover:border-emerald-500/40 disabled:cursor-not-allowed disabled:opacity-40"
                >
                  <ChevronLeft className="h-3.5 w-3.5" aria-hidden="true" />
                  <span>{t.screener.previousPage}</span>
                </button>
                <button
                  type="button"
                  disabled={data.page >= data.total_pages || isFetching}
                  onClick={() =>
                    updateFilters({
                      page: Math.min(data.total_pages, data.page + 1),
                    })
                  }
                  className="inline-flex cursor-pointer items-center gap-1 rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 font-semibold text-slate-200 transition-colors hover:border-emerald-500/40 disabled:cursor-not-allowed disabled:opacity-40"
                >
                  <span>{t.screener.nextPage}</span>
                  <ChevronRight className="h-3.5 w-3.5" aria-hidden="true" />
                </button>
              </div>
            </div>
          )}
        </div>
      </div>
    </section>
  );
}
