"use client";

import {
  Activity,
  CheckCircle2,
  Clock,
  Radio,
  RefreshCw,
  ShieldAlert,
  WifiOff,
} from "lucide-react";

import type { SystemStatusResponse } from "@/lib/api/types";
import { formatDateTime } from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";

interface StatusHeaderBannerProps {
  data: SystemStatusResponse | null;
  fetchState: "loading" | "ready" | "error";
  loading: boolean;
  autoRefresh: boolean;
  latencyMs: number | null;
  onRefresh: () => void;
  onToggleAutoRefresh: () => void;
}

export function StatusHeaderBanner({
  data,
  fetchState,
  loading,
  autoRefresh,
  latencyMs,
  onRefresh,
  onToggleAutoRefresh,
}: StatusHeaderBannerProps) {
  const { locale, t } = useLocale();
  const isHealthy = data !== null && data.overall_status === "healthy" && !data.drift_detected;

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div>
          <p className="text-xs font-semibold tracking-wider text-sky-400 uppercase">
            {t.statusPage.eyebrow}
          </p>
          <h1 className="mt-2 text-3xl font-extrabold tracking-tight text-white">
            {t.statusPage.title}
          </h1>
          <p className="mt-2 max-w-3xl text-sm leading-relaxed text-slate-400">
            {t.statusPage.subtitle}
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <span
            data-testid="status-source-badge"
            className={`inline-flex items-center gap-1.5 rounded-full border px-3 py-1.5 text-xs font-semibold ${
              fetchState === "ready"
                ? "border-emerald-500/35 bg-emerald-500/10 text-emerald-300"
                : fetchState === "loading"
                  ? "border-sky-500/35 bg-sky-500/10 text-sky-300"
                  : "border-rose-500/35 bg-rose-500/10 text-rose-300"
            }`}
          >
            {fetchState === "ready" ? (
              <Radio className="h-3.5 w-3.5 text-emerald-400" aria-hidden="true" />
            ) : fetchState === "loading" ? (
              <RefreshCw
                className="h-3.5 w-3.5 animate-spin text-sky-400"
                aria-hidden="true"
              />
            ) : (
              <WifiOff className="h-3.5 w-3.5 text-rose-400" aria-hidden="true" />
            )}
            <span>
              {fetchState === "ready"
                ? t.statusPage.liveSourceBadge
                : fetchState === "loading"
                  ? t.common.loading
                  : t.statusPage.unavailableBadge}
            </span>
          </span>

          <button
            type="button"
            onClick={onToggleAutoRefresh}
            aria-pressed={autoRefresh}
            className={`inline-flex cursor-pointer items-center gap-1.5 rounded-xl border px-3 py-2 text-xs font-semibold transition-colors ${
              autoRefresh
                ? "border-emerald-500/40 bg-emerald-500/10 text-emerald-300"
                : "border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-600"
            }`}
          >
            <Clock className="h-3.5 w-3.5" aria-hidden="true" />
            <span>
              {autoRefresh ? t.statusPage.autoRefreshOn : t.statusPage.autoRefreshOff}
            </span>
          </button>

          <button
            type="button"
            onClick={onRefresh}
            disabled={loading}
            className="inline-flex cursor-pointer items-center gap-1.5 rounded-xl border border-slate-700 bg-slate-900 px-3.5 py-2 text-xs font-semibold text-slate-100 transition-colors hover:border-sky-500/45 hover:text-sky-300 disabled:opacity-60"
          >
            <RefreshCw
              className={`h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`}
              aria-hidden="true"
            />
            <span>{loading ? t.statusPage.refreshing : t.statusPage.refreshNow}</span>
          </button>
        </div>
      </div>

      {/* Overall Health Strip */}
      <div
        className={`flex flex-wrap items-center justify-between gap-3 rounded-2xl border px-5 py-4 ${
          data === null
            ? fetchState === "error"
              ? "border-rose-500/40 bg-rose-500/10 text-rose-200"
              : "border-sky-500/35 bg-sky-500/10 text-sky-200"
            : isHealthy
              ? "border-emerald-500/35 bg-emerald-500/10 text-emerald-200"
              : "border-amber-500/40 bg-amber-500/10 text-amber-200"
        }`}
      >
        <div className="flex items-center gap-2.5 text-sm font-bold">
          {data === null ? (
            fetchState === "error" ? (
              <WifiOff className="h-5 w-5 shrink-0 text-rose-400" aria-hidden="true" />
            ) : (
              <RefreshCw
                className="h-5 w-5 shrink-0 animate-spin text-sky-400"
                aria-hidden="true"
              />
            )
          ) : isHealthy ? (
            <CheckCircle2 className="h-5 w-5 shrink-0 text-emerald-400" aria-hidden="true" />
          ) : (
            <ShieldAlert className="h-5 w-5 shrink-0 text-amber-400" aria-hidden="true" />
          )}
          <span>
            {data === null
              ? fetchState === "error"
                ? t.statusPage.overallUnavailable
                : t.statusPage.overallLoading
              : isHealthy
                ? t.statusPage.overallHealthy
                : t.statusPage.overallDegraded}
          </span>
        </div>

        {data !== null && (
          <div className="flex flex-wrap items-center gap-4 font-mono text-xs opacity-90">
            {latencyMs !== null && (
              <span className="inline-flex items-center gap-1.5">
                <Activity className="h-3.5 w-3.5" aria-hidden="true" />
                <span>
                  {t.statusPage.latencyLabel}: {latencyMs} ms
                </span>
              </span>
            )}
            <span>
              {t.statusPage.checkedAt}: {formatDateTime(data.checked_at_utc, locale)}
            </span>
          </div>
        )}
      </div>
    </div>
  );
}
