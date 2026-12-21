"use client";

import { RotateCcw, Search, SlidersHorizontal, X } from "lucide-react";

import type { RiskTier } from "@/lib/api/types";
import { useLocale } from "@/lib/i18n/LocaleProvider";
import type { ScreenerFilterState } from "@/lib/screener/query";

interface ScreenerFilterSidebarProps {
  filters: ScreenerFilterState;
  sectors: string[];
  activeCount: number;
  onChange: (patch: Partial<ScreenerFilterState>) => void;
  onReset: () => void;
  onCloseMobile?: () => void;
}

const RISK_OPTIONS: readonly (RiskTier | "")[] = ["", "SAFE", "WATCH", "HIGH_RISK"];

export function ScreenerFilterSidebar({
  filters,
  sectors,
  activeCount,
  onChange,
  onReset,
  onCloseMobile,
}: ScreenerFilterSidebarProps) {
  const { t } = useLocale();

  const inputClass =
    "h-9 w-full rounded-lg border border-slate-700/80 bg-slate-950/80 px-3 text-xs text-white placeholder-slate-500 tabular-nums focus:border-emerald-400 focus:ring-2 focus:ring-emerald-500/20 focus:outline-none";

  return (
    <div className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5">
      <div className="flex items-center justify-between gap-2 border-b border-slate-800/80 pb-3.5">
        <div className="flex items-center gap-2">
          <SlidersHorizontal className="h-4 w-4 text-emerald-400" aria-hidden="true" />
          <h3 className="text-sm font-bold text-white">{t.screener.filtersTitle}</h3>
          {activeCount > 0 && (
            <span className="inline-flex h-5 min-w-5 items-center justify-center rounded-full bg-emerald-500/20 px-1.5 font-mono text-[11px] font-bold text-emerald-300">
              {activeCount}
            </span>
          )}
        </div>
        <div className="flex items-center gap-1.5">
          {activeCount > 0 && (
            <button
              type="button"
              onClick={onReset}
              data-testid="screener-reset-filters"
              className="inline-flex cursor-pointer items-center gap-1 rounded-lg px-2 py-1 text-xs font-medium text-slate-300 transition-colors hover:bg-slate-800 hover:text-white"
            >
              <RotateCcw className="h-3 w-3" aria-hidden="true" />
              <span>{t.screener.resetFilters}</span>
            </button>
          )}
          {onCloseMobile && (
            <button
              type="button"
              onClick={onCloseMobile}
              aria-label={t.screener.closeFilters}
              className="inline-flex h-7 w-7 cursor-pointer items-center justify-center rounded-lg border border-slate-700 bg-slate-900 text-slate-300 hover:text-white lg:hidden"
            >
              <X className="h-4 w-4" aria-hidden="true" />
            </button>
          )}
        </div>
      </div>

      <div className="mt-4 space-y-4">
        {/* Search */}
        <div>
          <label
            htmlFor="screener-search"
            className="block text-xs font-semibold text-slate-300"
          >
            {t.screener.searchLabel}
          </label>
          <div className="relative mt-1.5">
            <Search
              className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-slate-500"
              aria-hidden="true"
            />
            <input
              id="screener-search"
              type="text"
              value={filters.q}
              onChange={(e) => onChange({ q: e.target.value })}
              placeholder={t.screener.searchPlaceholder}
              className={`${inputClass} pl-8`}
            />
          </div>
        </div>

        {/* Sector */}
        <div>
          <label
            htmlFor="screener-sector"
            className="block text-xs font-semibold text-slate-300"
          >
            {t.screener.sectorLabel}
          </label>
          <select
            id="screener-sector"
            value={filters.sector}
            onChange={(e) => onChange({ sector: e.target.value })}
            className={`${inputClass} mt-1.5 cursor-pointer`}
          >
            <option value="">{t.screener.allSectors}</option>
            {sectors.map((sec) => (
              <option key={sec} value={sec}>
                {sec}
              </option>
            ))}
          </select>
        </div>

        {/* ML Risk Tier */}
        <div>
          <span className="block text-xs font-semibold text-slate-300">
            {t.screener.riskTierLabel}
          </span>
          <div className="mt-1.5 grid grid-cols-2 gap-1.5">
            {RISK_OPTIONS.map((option) => {
              const active = filters.riskTier === option;
              const label =
                option === "" ? t.screener.allRiskTiers : t.common.riskTiers[option];
              return (
                <button
                  key={option || "ALL"}
                  type="button"
                  onClick={() => onChange({ riskTier: option })}
                  aria-pressed={active}
                  data-testid={`risk-filter-${option || "ALL"}`}
                  className={`cursor-pointer rounded-lg border px-2.5 py-1.5 text-xs font-semibold transition-colors ${
                    active
                      ? option === "HIGH_RISK"
                        ? "border-rose-500/60 bg-rose-500/20 text-rose-200"
                        : option === "WATCH"
                          ? "border-amber-500/60 bg-amber-500/20 text-amber-200"
                          : "border-emerald-500/60 bg-emerald-500/20 text-emerald-200"
                      : "border-slate-700/80 bg-slate-950/70 text-slate-300 hover:border-slate-600 hover:text-white"
                  }`}
                >
                  {label}
                </button>
              );
            })}
          </div>
        </div>

        {/* PER Range */}
        <div>
          <span className="block text-xs font-semibold text-slate-300">
            {t.screener.perRangeLabel}
          </span>
          <div className="mt-1.5 grid grid-cols-2 gap-2">
            <input
              type="number"
              step="0.5"
              aria-label={`${t.screener.perRangeLabel} ${t.screener.minPlaceholder}`}
              value={filters.minPer}
              onChange={(e) => onChange({ minPer: e.target.value })}
              placeholder={t.screener.minPlaceholder}
              className={inputClass}
            />
            <input
              type="number"
              step="0.5"
              aria-label={`${t.screener.perRangeLabel} ${t.screener.maxPlaceholder}`}
              value={filters.maxPer}
              onChange={(e) => onChange({ maxPer: e.target.value })}
              placeholder={t.screener.maxPlaceholder}
              className={inputClass}
            />
          </div>
        </div>

        {/* PBV Range */}
        <div>
          <span className="block text-xs font-semibold text-slate-300">
            {t.screener.pbvRangeLabel}
          </span>
          <div className="mt-1.5 grid grid-cols-2 gap-2">
            <input
              type="number"
              step="0.1"
              aria-label={`${t.screener.pbvRangeLabel} ${t.screener.minPlaceholder}`}
              value={filters.minPbv}
              onChange={(e) => onChange({ minPbv: e.target.value })}
              placeholder={t.screener.minPlaceholder}
              className={inputClass}
            />
            <input
              type="number"
              step="0.1"
              aria-label={`${t.screener.pbvRangeLabel} ${t.screener.maxPlaceholder}`}
              value={filters.maxPbv}
              onChange={(e) => onChange({ maxPbv: e.target.value })}
              placeholder={t.screener.maxPlaceholder}
              className={inputClass}
            />
          </div>
        </div>

        {/* ROE / DER / Dividend Yield */}
        <div className="grid grid-cols-2 gap-2">
          <div>
            <label
              htmlFor="screener-min-roe"
              className="block text-xs font-semibold text-slate-300"
            >
              {t.screener.minRoeLabel}
            </label>
            <input
              id="screener-min-roe"
              type="number"
              step="1"
              value={filters.minRoe}
              onChange={(e) => onChange({ minRoe: e.target.value })}
              placeholder="12"
              className={`${inputClass} mt-1.5`}
            />
          </div>
          <div>
            <label
              htmlFor="screener-max-der"
              className="block text-xs font-semibold text-slate-300"
            >
              {t.screener.maxDerLabel}
            </label>
            <input
              id="screener-max-der"
              type="number"
              step="0.5"
              value={filters.maxDer}
              onChange={(e) => onChange({ maxDer: e.target.value })}
              placeholder="2.5"
              className={`${inputClass} mt-1.5`}
            />
          </div>
        </div>

        <div>
          <label
            htmlFor="screener-min-yield"
            className="block text-xs font-semibold text-slate-300"
          >
            {t.screener.minYieldLabel}
          </label>
          <input
            id="screener-min-yield"
            type="number"
            min="0"
            max="100"
            step="0.5"
            value={filters.minDividendYield}
            onChange={(e) => onChange({ minDividendYield: e.target.value })}
            placeholder="4.0"
            className={`${inputClass} mt-1.5`}
          />
        </div>

        {/* FCA / Special Monitoring Toggle */}
        <label className="flex cursor-pointer items-center gap-2.5 rounded-xl border border-slate-800 bg-slate-950/60 px-3 py-2.5 text-xs font-medium text-slate-200 transition-colors hover:border-rose-500/40">
          <input
            type="checkbox"
            checked={filters.onlyFca}
            onChange={(e) => onChange({ onlyFca: e.target.checked })}
            className="h-4 w-4 rounded border-slate-600 bg-slate-900 accent-rose-500"
          />
          <span>{t.screener.onlyFcaLabel}</span>
        </label>

        {onCloseMobile && (
          <button
            type="button"
            onClick={onCloseMobile}
            className="w-full cursor-pointer rounded-xl bg-emerald-500 py-2.5 text-xs font-bold text-slate-950 transition-colors hover:bg-emerald-400 lg:hidden"
          >
            {t.screener.closeFilters}
          </button>
        )}
      </div>
    </div>
  );
}
