"use client";

import { useState, type FormEvent } from "react";
import Link from "next/link";
import { AlertTriangle, Bell, Plus, Star, Trash2 } from "lucide-react";

import { RiskTierBadge } from "@/components/screener/RiskTierBadge";
import type { PlanTier, WatchlistItem, WatchlistUpsertRequest } from "@/lib/api/types";
import { formatIdr, formatPercent, normalizeTicker } from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";
import { FREE_WATCHLIST_LIMIT } from "@/lib/watchlist/session";

const DEFAULT_QUICK_ADD_SUGGESTIONS = [
  "BBCA",
  "BBRI",
  "BMRI",
  "BBNI",
  "ASII",
  "TLKM",
  "UNVR",
  "WSKT",
] as const;

type AlertPrefKey =
  | "alert_on_disclosure"
  | "alert_on_anomaly"
  | "alert_on_dividend"
  | "alert_on_risk_shift";

interface WatchlistManagerProps {
  items: WatchlistItem[];
  planTier: PlanTier;
  watchlistLimit: number | null;
  limitWarning: boolean;
  busy: boolean;
  quickAddSuggestions?: readonly string[];
  onAddTicker: (ticker: string) => Promise<void>;
  onToggleAlert: (item: WatchlistItem, key: AlertPrefKey) => Promise<void>;
  onRemoveTicker: (ticker: string) => Promise<void>;
}

export function WatchlistManager({
  items,
  planTier,
  watchlistLimit,
  limitWarning,
  busy,
  quickAddSuggestions,
  onAddTicker,
  onToggleAlert,
  onRemoveTicker,
}: WatchlistManagerProps) {
  const { locale, t } = useLocale();
  const [tickerInput, setTickerInput] = useState("");
  const suggestions =
    quickAddSuggestions && quickAddSuggestions.length > 0
      ? quickAddSuggestions
      : DEFAULT_QUICK_ADD_SUGGESTIONS;

  const watchedSet = new Set(items.map((item) => item.ticker));
  const effectiveLimit = watchlistLimit ?? (planTier === "PRO" ? null : FREE_WATCHLIST_LIMIT);
  const quotaText =
    effectiveLimit === null
      ? t.watchlistPage.manager.quotaPro.replace("{count}", String(items.length))
      : t.watchlistPage.manager.quotaFree
          .replace("{count}", String(items.length))
          .replace("{limit}", String(effectiveLimit));

  const quotaPct =
    effectiveLimit === null
      ? 100
      : Math.min(100, Math.round((items.length / Math.max(1, effectiveLimit)) * 100));

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const cleaned = normalizeTicker(tickerInput);
    if (!cleaned) return;
    await onAddTicker(cleaned);
    setTickerInput("");
  }

  const alertPrefs: Array<{
    key: AlertPrefKey;
    label: string;
  }> = [
    { key: "alert_on_disclosure", label: t.watchlistPage.manager.alerts.disclosure },
    { key: "alert_on_anomaly", label: t.watchlistPage.manager.alerts.anomaly },
    { key: "alert_on_dividend", label: t.watchlistPage.manager.alerts.dividend },
    { key: "alert_on_risk_shift", label: t.watchlistPage.manager.alerts.riskShift },
  ];

  return (
    <section
      data-testid="watchlist-manager"
      className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5 sm:p-6"
    >
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div className="flex items-start gap-2.5">
          <span className="flex h-9 w-9 shrink-0 items-center justify-center rounded-xl border border-emerald-500/30 bg-emerald-500/12 text-emerald-400">
            <Star className="h-5 w-5" aria-hidden="true" />
          </span>
          <div>
            <h2 className="text-base font-bold text-white">
              {t.watchlistPage.manager.title}
            </h2>
            <p className="mt-0.5 font-mono text-xs text-slate-400">{quotaText}</p>
          </div>
        </div>

        <span
          className={`rounded-full border px-2.5 py-0.5 font-mono text-xs font-bold ${
            planTier === "PRO"
              ? "border-emerald-500/40 bg-emerald-500/15 text-emerald-300"
              : "border-slate-700 bg-slate-900 text-slate-300"
          }`}
        >
          {planTier}
        </span>
      </div>

      {effectiveLimit !== null && (
        <div className="mt-3 h-1.5 overflow-hidden rounded-full bg-slate-800">
          <div
            style={{ width: `${quotaPct}%` }}
            className={`h-full rounded-full transition-all ${
              items.length >= effectiveLimit ? "bg-amber-400" : "bg-emerald-500"
            }`}
          />
        </div>
      )}

      {/* Add Ticker Input */}
      <form onSubmit={(e) => void handleSubmit(e)} className="mt-4 flex flex-col gap-2 sm:flex-row">
        <input
          type="text"
          value={tickerInput}
          onChange={(e) => setTickerInput(e.target.value)}
          placeholder={t.watchlistPage.manager.addPlaceholder}
          data-testid="watchlist-add-input"
          className="h-10 flex-1 rounded-xl border border-slate-700/80 bg-slate-950/80 px-3.5 text-sm text-white placeholder-slate-500 focus:border-emerald-400 focus:outline-none"
        />
        <button
          type="submit"
          disabled={busy}
          data-testid="watchlist-add-submit"
          className="inline-flex h-10 cursor-pointer items-center justify-center gap-1.5 rounded-xl bg-emerald-500 px-4 text-sm font-bold text-slate-950 transition-colors hover:bg-emerald-400 disabled:opacity-50"
        >
          <Plus className="h-4 w-4" aria-hidden="true" />
          <span>{t.watchlistPage.manager.addButton}</span>
        </button>
      </form>

      {/* Quick-Add Ticker Chips */}
      <div className="mt-3 flex flex-wrap items-center gap-1.5">
        <span className="text-[11px] font-medium text-slate-400">
          {t.watchlistPage.manager.quickAddLabel}:
        </span>
        {suggestions.map((sym) => {
          const exists = watchedSet.has(sym);
          return (
            <button
              key={sym}
              type="button"
              disabled={busy || exists}
              onClick={() => void onAddTicker(sym)}
              data-testid={`quick-add-${sym}`}
              className={`cursor-pointer rounded-lg border px-2 py-0.5 font-mono text-[11px] font-semibold transition-colors ${
                exists
                  ? "cursor-default border-emerald-500/30 bg-emerald-500/10 text-emerald-300/70"
                  : "border-slate-700 bg-slate-900 text-slate-300 hover:border-emerald-500/50 hover:text-emerald-300"
              }`}
            >
              {exists ? `✓ ${sym}` : `+ ${sym}`}
            </button>
          );
        })}
      </div>

      {/* FREE Plan 5-Ticker Limit Warning */}
      {limitWarning && (
        <div
          data-testid="watchlist-limit-banner"
          className="mt-4 flex items-start gap-2.5 rounded-xl border border-amber-500/40 bg-amber-500/10 px-3.5 py-3 text-xs text-amber-200"
        >
          <AlertTriangle
            className="mt-0.5 h-4 w-4 shrink-0 text-amber-400"
            aria-hidden="true"
          />
          <p className="leading-relaxed">{t.watchlistPage.manager.limitReachedBanner}</p>
        </div>
      )}

      {/* Watchlist Items */}
      {items.length === 0 ? (
        <div className="mt-5 rounded-xl border border-dashed border-slate-800 bg-slate-950/50 px-5 py-8 text-center">
          <p className="text-sm font-bold text-white">{t.watchlistPage.manager.emptyTitle}</p>
          <p className="mt-1 text-xs text-slate-400">{t.watchlistPage.manager.emptyBody}</p>
        </div>
      ) : (
        <ul className="mt-5 space-y-3" data-testid="watchlist-items-list">
          {items.map((item) => {
            const change = item.daily_change_pct;
            const changeClass =
              change === null
                ? "text-slate-400"
                : change > 0
                  ? "text-emerald-400"
                  : change < 0
                    ? "text-rose-400"
                    : "text-slate-400";

            return (
              <li
                key={item.ticker}
                data-testid={`watchlist-row-${item.ticker}`}
                className="rounded-xl border border-slate-800/90 bg-slate-950/60 p-4"
              >
                <div className="flex flex-wrap items-start justify-between gap-3">
                  <div className="min-w-0">
                    <div className="flex flex-wrap items-center gap-2">
                      <Link
                        href={`/ticker/${item.ticker}`}
                        className="font-mono text-base font-bold text-white transition-colors hover:text-emerald-300"
                      >
                        {item.ticker}
                      </Link>
                      <RiskTierBadge tier={item.risk_tier} />
                      {item.dividend_yield_pct !== null && (
                        <span className="rounded-md bg-emerald-500/10 px-2 py-0.5 font-mono text-[11px] font-semibold text-emerald-300">
                          Yield {formatPercent(item.dividend_yield_pct, locale)}
                        </span>
                      )}
                    </div>
                    <p className="mt-1 truncate text-xs text-slate-400">
                      {item.company_name}
                    </p>
                  </div>

                  <div className="flex items-center gap-3">
                    <div className="text-right font-mono tabular-nums">
                      <p className="text-sm font-bold text-white">
                        {formatIdr(item.close_price, locale)}
                      </p>
                      <p className={`text-[11px] font-semibold ${changeClass}`}>
                        {formatPercent(change, locale, { signed: true })}
                      </p>
                    </div>

                    <button
                      type="button"
                      disabled={busy}
                      onClick={() => void onRemoveTicker(item.ticker)}
                      aria-label={`${t.watchlistPage.manager.removeButton} ${item.ticker}`}
                      data-testid={`watchlist-remove-${item.ticker}`}
                      className="inline-flex h-8 w-8 cursor-pointer items-center justify-center rounded-lg border border-slate-700 bg-slate-900 text-slate-400 transition-colors hover:border-rose-500/40 hover:text-rose-400"
                    >
                      <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
                    </button>
                  </div>
                </div>

                {/* Alert Preference Toggles */}
                <div className="mt-3 flex flex-wrap items-center gap-1.5 border-t border-slate-800/80 pt-3">
                  <Bell className="mr-1 h-3.5 w-3.5 text-slate-500" aria-hidden="true" />
                  {alertPrefs.map((pref) => {
                    const enabled = item[pref.key];
                    return (
                      <button
                        key={pref.key}
                        type="button"
                        disabled={busy}
                        aria-pressed={enabled}
                        onClick={() => void onToggleAlert(item, pref.key)}
                        data-testid={`alert-toggle-${item.ticker}-${pref.key}`}
                        className={`cursor-pointer rounded-lg border px-2.5 py-1 text-[11px] font-semibold transition-colors ${
                          enabled
                            ? "border-emerald-500/40 bg-emerald-500/15 text-emerald-300"
                            : "border-slate-800 bg-slate-900/70 text-slate-500 hover:text-slate-300"
                        }`}
                      >
                        {pref.label}
                      </button>
                    );
                  })}
                </div>
              </li>
            );
          })}
        </ul>
      )}
    </section>
  );
}

export type { WatchlistUpsertRequest };
