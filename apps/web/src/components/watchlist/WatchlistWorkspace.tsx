"use client";

import { useCallback, useEffect, useMemo, useState } from "react";
import { AlertTriangle, LogOut, RefreshCw, UserCheck, WifiOff } from "lucide-react";

import { DeveloperApiPanel } from "@/components/watchlist/DeveloperApiPanel";
import { DividendCalendarPanel } from "@/components/watchlist/DividendCalendarPanel";
import { PortfolioRecommenderPanel } from "@/components/watchlist/PortfolioRecommenderPanel";
import { ProUpgradeCard } from "@/components/watchlist/ProUpgradeCard";
import { TelegramConnectCard } from "@/components/watchlist/TelegramConnectCard";
import { WatchlistManager } from "@/components/watchlist/WatchlistManager";
import { WatchlistSignInCard } from "@/components/watchlist/WatchlistSignInCard";
import {
  arthalaApi,
  ArthalaApiError,
  type PlanTier,
  type ScreenerItem,
  type WatchlistItem,
  type WatchlistResponse,
} from "@/lib/api";
import { normalizeTicker } from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";
import {
  canAddTickerToWatchlist,
  createWatchlistItemFromScreener,
  FREE_WATCHLIST_LIMIT,
  hydrateWatchlistItemsWithScreener,
  type WebUserSession,
} from "@/lib/watchlist/session";
import {
  setLocalWatchlistItems,
  setWebSession,
  useLocalWatchlist,
  useWebSession,
} from "@/lib/watchlist/useWatchlistStore";

export function WatchlistWorkspace() {
  const { t } = useLocale();
  const session = useWebSession();
  const localItems = useLocalWatchlist();

  const [liveData, setLiveData] = useState<WatchlistResponse | null>(null);
  const [watchlistStatus, setWatchlistStatus] = useState<"idle" | "loading" | "ready" | "error">(
    "idle",
  );
  const [watchlistRetryNonce, setWatchlistRetryNonce] = useState(0);
  const [liveScreenerItems, setLiveScreenerItems] = useState<ScreenerItem[]>([]);
  const [limitWarning, setLimitWarning] = useState(false);
  const [busy, setBusy] = useState(false);
  const [syncError, setSyncError] = useState<string | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    let cancelled = false;

    async function loadLiveScreenerSnapshot() {
      try {
        const res = await arthalaApi.getScreener(
          {
            page: 1,
            page_size: 100,
            sort_by: "market_cap_idr",
            sort_dir: "desc",
          },
          { signal: controller.signal },
        );
        if (!cancelled && res.items.length > 0) {
          setLiveScreenerItems(res.items);
        }
      } catch {
        // Screener enrichment is best-effort for quick-add chips and legacy local sessions.
      }
    }

    void loadLiveScreenerSnapshot();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, []);

  const sessionMode = session?.mode;
  const sessionToken = session?.accessToken;

  useEffect(() => {
    if (sessionMode !== "jwt" || !sessionToken) {
      return;
    }
    const controller = new AbortController();
    let cancelled = false;

    async function loadLiveWatchlist() {
      setWatchlistStatus("loading");
      setBusy(true);
      setSyncError(null);
      try {
        const res = await arthalaApi.getWatchlist(sessionToken!, {
          signal: controller.signal,
        });
        if (!cancelled) {
          setLiveData(res);
          setWatchlistStatus("ready");
        }
      } catch (err) {
        if (controller.signal.aborted || cancelled) return;
        setLiveData(null);
        setWatchlistStatus("error");
        if (err instanceof ArthalaApiError && err.status === 401) {
          setSyncError(t.watchlistPage.auth.sessionExpiredNotice);
        } else {
          setSyncError(t.watchlistPage.manager.unavailableBody);
        }
      } finally {
        if (!cancelled) {
          setBusy(false);
        }
      }
    }

    void loadLiveWatchlist();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [
    sessionMode,
    sessionToken,
    watchlistRetryNonce,
    t.watchlistPage.auth.sessionExpiredNotice,
    t.watchlistPage.manager.unavailableBody,
  ]);

  const handleRefreshTelegramStatus = useCallback(async () => {
    if (sessionMode !== "jwt" || !sessionToken) {
      return;
    }
    setSyncError(null);
    try {
      const res = await arthalaApi.getWatchlist(sessionToken);
      setLiveData(res);
      setWatchlistStatus("ready");
    } catch (err) {
      if (err instanceof ArthalaApiError && err.status === 401) {
        setSyncError(t.watchlistPage.auth.sessionExpiredNotice);
      } else {
        setSyncError(t.watchlistPage.manager.unavailableBody);
      }
    }
  }, [
    sessionMode,
    sessionToken,
    t.watchlistPage.auth.sessionExpiredNotice,
    t.watchlistPage.manager.unavailableBody,
  ]);

  const liveScreenerMap = useMemo(() => {
    const map = new Map<string, ScreenerItem>();
    for (const row of liveScreenerItems) {
      map.set(normalizeTicker(row.ticker), row);
    }
    return map;
  }, [liveScreenerItems]);

  const hydratedLocalItems = useMemo(() => {
    // Strip any unverified/stale market figures from legacy local storage until live screener hydrates them.
    const sanitized = localItems.map((item) => ({
      ...item,
      as_of_date: null,
      close_price: null,
      daily_change_pct: null,
      dividend_yield_pct: null,
      distress_prob: null,
      risk_tier: null,
    }));
    return hydrateWatchlistItemsWithScreener(sanitized, liveScreenerItems);
  }, [localItems, liveScreenerItems]);

  const quickAddTickers = useMemo(
    () =>
      liveScreenerItems.length > 0
        ? liveScreenerItems.slice(0, 8).map((row) => row.ticker)
        : undefined,
    [liveScreenerItems],
  );

  const isJwtSession = session?.mode === "jwt" && Boolean(session.accessToken);
  const isLiveMode = isJwtSession && liveData !== null;
  const activeItems = useMemo<WatchlistItem[]>(
    () => (isJwtSession ? (liveData?.items ?? []) : hydratedLocalItems),
    [isJwtSession, liveData, hydratedLocalItems],
  );
  const activePlanTier: PlanTier = isLiveMode
    ? liveData.plan_tier
    : (session?.planTier ?? "FREE");
  const activeLimit: number | null = isLiveMode
    ? liveData.watchlist_limit
    : activePlanTier === "PRO"
      ? null
      : FREE_WATCHLIST_LIMIT;

  const effectiveSession: WebUserSession | null = session
    ? {
        ...session,
        planTier: activePlanTier,
        telegramConnected: isLiveMode
          ? liveData.telegram_connected
          : session.telegramConnected,
        proExpiresAt: isLiveMode ? liveData.pro_expires_at : session.proExpiresAt,
      }
    : null;

  const watchedTickers = useMemo(
    () => new Set(activeItems.map((item) => item.ticker)),
    [activeItems],
  );

  function handleSignIn(nextSession: WebUserSession) {
    setLimitWarning(false);
    setSyncError(null);
    setLiveData(null);
    setWatchlistStatus("loading");
    setWebSession(nextSession);
  }

  function handleSignOut() {
    setLimitWarning(false);
    setSyncError(null);
    setLiveData(null);
    setWatchlistStatus("idle");
    setWebSession(null);
  }

  async function handleAddTicker(rawTicker: string) {
    const ticker = normalizeTicker(rawTicker);
    if (!ticker) return;
    setLimitWarning(false);
    setSyncError(null);

    if (isJwtSession && session?.accessToken) {
      if (!liveData) return;
      setBusy(true);
      try {
        const added = await arthalaApi.upsertWatchlistItem(
          { ticker },
          session.accessToken,
        );
        setLiveData((prev) => {
          if (!prev) return prev;
          const rest = prev.items.filter((i) => i.ticker !== added.ticker);
          return {
            ...prev,
            items: [...rest, added].sort((a, b) => a.ticker.localeCompare(b.ticker)),
          };
        });
      } catch (err) {
        if (err instanceof ArthalaApiError && err.status === 403) {
          setLimitWarning(true);
        } else {
          setSyncError(err instanceof Error ? err.message : "Failed to add ticker");
        }
      } finally {
        setBusy(false);
      }
      return;
    }

    const check = canAddTickerToWatchlist(localItems, ticker, activePlanTier);
    if (!check.allowed) {
      if (check.reason === "limit_reached") {
        setLimitWarning(true);
      }
      return;
    }
    if (check.reason === "duplicate") return;

    const created = createWatchlistItemFromScreener(ticker, liveScreenerMap);
    if (!created) return;
    const next = [...hydratedLocalItems, created].sort((a, b) =>
      a.ticker.localeCompare(b.ticker),
    );
    setLocalWatchlistItems(next);
  }

  async function handleToggleAlert(
    item: WatchlistItem,
    key:
      | "alert_on_disclosure"
      | "alert_on_anomaly"
      | "alert_on_dividend"
      | "alert_on_risk_shift",
  ) {
    const updated: WatchlistItem = { ...item, [key]: !item[key] };

    if (isJwtSession && session?.accessToken) {
      if (!liveData) return;
      setBusy(true);
      try {
        const saved = await arthalaApi.upsertWatchlistItem(
          {
            ticker: item.ticker,
            alert_on_disclosure: updated.alert_on_disclosure,
            alert_on_anomaly: updated.alert_on_anomaly,
            alert_on_dividend: updated.alert_on_dividend,
            alert_on_risk_shift: updated.alert_on_risk_shift,
          },
          session.accessToken,
        );
        setLiveData((prev) =>
          prev
            ? {
                ...prev,
                items: prev.items.map((row) =>
                  row.ticker === saved.ticker ? saved : row,
                ),
              }
            : prev,
        );
      } finally {
        setBusy(false);
      }
      return;
    }

    setLocalWatchlistItems(
      hydratedLocalItems.map((row) => (row.ticker === item.ticker ? updated : row)),
    );
  }

  async function handleRemoveTicker(ticker: string) {
    setLimitWarning(false);

    if (isJwtSession && session?.accessToken) {
      if (!liveData) return;
      setBusy(true);
      try {
        await arthalaApi.deleteWatchlistItem(ticker, session.accessToken);
        setLiveData((prev) =>
          prev
            ? {
                ...prev,
                items: prev.items.filter((row) => row.ticker !== ticker),
              }
            : prev,
        );
      } finally {
        setBusy(false);
      }
      return;
    }

    setLocalWatchlistItems(hydratedLocalItems.filter((row) => row.ticker !== ticker));
  }

  return (
    <div className="mx-auto max-w-7xl space-y-6 px-4 py-8 sm:px-6 lg:px-8">
      {/* Page Header + Signed-In Account Strip */}
      <header className="flex flex-wrap items-start justify-between gap-4">
        <div>
          <p className="text-xs font-semibold tracking-wider text-emerald-400 uppercase">
            {t.watchlistPage.eyebrow}
          </p>
          <h1 className="mt-1.5 text-2xl font-extrabold tracking-tight text-white sm:text-3xl">
            {t.watchlistPage.title}
          </h1>
          <p className="mt-1.5 max-w-2xl text-sm leading-relaxed text-slate-400">
            {t.watchlistPage.subtitle}
          </p>
        </div>

        {effectiveSession && (
          <div
            data-testid="watchlist-session-pill"
            className="flex flex-wrap items-center gap-3 rounded-2xl border border-slate-800 bg-[#0c1424] px-4 py-2.5 text-xs"
          >
            <span className="flex h-8 w-8 items-center justify-center rounded-lg bg-emerald-500/15 text-emerald-400">
              <UserCheck className="h-4 w-4" aria-hidden="true" />
            </span>
            <div>
              <p className="font-semibold text-white">
                {effectiveSession.fullName}{" "}
                <span className="font-mono text-[11px] text-emerald-300">
                  ({effectiveSession.planTier})
                </span>
              </p>
              <p className="text-[11px] text-slate-400">
                {effectiveSession.email} •{" "}
                {isJwtSession
                  ? t.watchlistPage.auth.modeLive
                  : t.watchlistPage.auth.modeLocal}
              </p>
            </div>
            <button
              type="button"
              onClick={handleSignOut}
              data-testid="watchlist-signout-btn"
              className="inline-flex cursor-pointer items-center gap-1 rounded-lg border border-slate-700 bg-slate-900 px-2.5 py-1.5 font-semibold text-slate-300 transition-colors hover:border-rose-500/40 hover:text-rose-300"
            >
              <LogOut className="h-3.5 w-3.5" aria-hidden="true" />
              <span>{t.watchlistPage.auth.signOutButton}</span>
            </button>
          </div>
        )}
      </header>

      {effectiveSession && effectiveSession.mode === "local" && (
        <div
          data-testid="legacy-local-session-banner"
          className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-amber-500/35 bg-amber-500/10 px-4 py-3 text-xs text-amber-200"
        >
          <div className="flex items-start gap-2">
            <AlertTriangle
              className="mt-0.5 h-4 w-4 shrink-0 text-amber-400"
              aria-hidden="true"
            />
            <p className="leading-relaxed">
              {t.watchlistPage.auth.legacyLocalSessionBanner}
            </p>
          </div>
          <button
            type="button"
            onClick={handleSignOut}
            className="shrink-0 cursor-pointer rounded-lg bg-amber-400 px-3 py-1.5 text-xs font-bold text-slate-950 transition-colors hover:bg-amber-300"
          >
            {t.watchlistPage.auth.switchToAccountButton}
          </button>
        </div>
      )}

      {syncError && isLiveMode && (
        <div className="rounded-xl border border-amber-500/35 bg-amber-500/10 px-4 py-3 text-xs text-amber-200">
          {syncError}
        </div>
      )}

      {/* Auth Gate OR Active Watchlist + Telegram Linking Grid */}
      {!effectiveSession ? (
        <WatchlistSignInCard onSignIn={handleSignIn} />
      ) : (
        <div className="grid items-start gap-6 lg:grid-cols-12">
          <div className="min-w-0 lg:col-span-7">
            {isJwtSession && liveData === null && watchlistStatus === "error" ? (
              <section
                role="alert"
                data-testid="watchlist-error-state"
                className="rounded-2xl border border-rose-500/30 bg-[#0c1424] px-6 py-12 text-center"
              >
                <span className="mx-auto inline-flex h-11 w-11 items-center justify-center rounded-xl border border-rose-500/35 bg-rose-500/10 text-rose-400">
                  <WifiOff className="h-5 w-5" aria-hidden="true" />
                </span>
                <h2 className="mt-4 text-base font-bold text-white">
                  {t.watchlistPage.manager.unavailableTitle}
                </h2>
                <p className="mx-auto mt-2 max-w-md text-xs leading-relaxed text-slate-400">
                  {syncError ?? t.watchlistPage.manager.unavailableBody}
                </p>
                <div className="mt-5 flex flex-wrap items-center justify-center gap-2.5">
                  <button
                    type="button"
                    onClick={() => setWatchlistRetryNonce((n) => n + 1)}
                    className="inline-flex cursor-pointer items-center gap-1.5 rounded-xl bg-emerald-500 px-4 py-2 text-xs font-bold text-slate-950 transition-colors hover:bg-emerald-400"
                  >
                    <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
                    <span>{t.screener.retryLive}</span>
                  </button>
                  <button
                    type="button"
                    onClick={handleSignOut}
                    className="inline-flex cursor-pointer items-center gap-1.5 rounded-xl border border-slate-700 bg-slate-900 px-4 py-2 text-xs font-semibold text-slate-200 transition-colors hover:border-slate-500"
                  >
                    <LogOut className="h-3.5 w-3.5" aria-hidden="true" />
                    <span>{t.watchlistPage.auth.signOutButton}</span>
                  </button>
                </div>
              </section>
            ) : isJwtSession && liveData === null ? (
              <section
                aria-busy="true"
                data-testid="watchlist-loading-state"
                className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5 sm:p-6"
              >
                <div className="flex items-center gap-2 text-xs font-semibold text-sky-300">
                  <RefreshCw className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
                  <span>{t.watchlistPage.manager.loadingTitle}</span>
                </div>
                <div className="mt-4 space-y-3">
                  {Array.from({ length: 3 }).map((_, idx) => (
                    <div
                      key={idx}
                      className="rounded-xl border border-slate-800/80 bg-slate-950/60 p-4"
                    >
                      <div className="flex items-center justify-between gap-3">
                        <div className="h-5 w-28 animate-pulse rounded bg-slate-800" />
                        <div className="h-5 w-20 animate-pulse rounded bg-slate-800/80" />
                      </div>
                      <div className="mt-3 h-3.5 w-48 animate-pulse rounded bg-slate-800/70" />
                    </div>
                  ))}
                </div>
              </section>
            ) : (
              <WatchlistManager
                items={activeItems}
                planTier={activePlanTier}
                watchlistLimit={activeLimit}
                limitWarning={limitWarning}
                busy={busy}
                quickAddSuggestions={quickAddTickers}
                onAddTicker={handleAddTicker}
                onToggleAlert={handleToggleAlert}
                onRemoveTicker={handleRemoveTicker}
              />
            )}
          </div>
          <div className="min-w-0 lg:col-span-5">
            <TelegramConnectCard
              session={effectiveSession}
              onRefreshStatus={handleRefreshTelegramStatus}
              onSwitchToAccount={handleSignOut}
            />
          </div>
        </div>
      )}

      {/* v2 Personalized Portfolio Risk & Diversification Recommender */}
      <PortfolioRecommenderPanel
        accessToken={isLiveMode && session?.accessToken ? session.accessToken : null}
        watchedTickers={watchedTickers}
        canAddToWatchlist={Boolean(effectiveSession) && (!isJwtSession || isLiveMode)}
        busy={busy}
        onAddTicker={handleAddTicker}
      />

      {/* Upcoming IDX Dividend Cum-Date Calendar (always visible for SEO & investors) */}
      <DividendCalendarPanel watchedTickers={watchedTickers} />

      {/* v2 Pro Developer API Tier: Scoped API Keys, Rate Limits & Usage Metering */}
      <DeveloperApiPanel
        key={isJwtSession && session?.accessToken ? session.accessToken : "anon"}
        accessToken={isJwtSession && session?.accessToken ? session.accessToken : null}
      />

      {/* Free vs Pro (Mayar.id QRIS) Upgrade CTA */}
      <ProUpgradeCard userEmail={effectiveSession?.email ?? null} />
    </div>
  );
}
