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
import type { PreviewScenario } from "@/lib/status/demoStatus";

interface StatusHeaderBannerProps {
  data: SystemStatusResponse;
  sourceMode: "live" | "preview";
  loading: boolean;
  autoRefresh: boolean;
  latencyMs: number | null;
  previewScenario: PreviewScenario;
  onRefresh: () => void;
  onToggleAutoRefresh: () => void;
  onChangePreviewScenario: (scenario: PreviewScenario) => void;
}

export function StatusHeaderBanner({
  data,
  sourceMode,
  loading,
  autoRefresh,
  latencyMs,
  previewScenario,
  onRefresh,
  onToggleAutoRefresh,
  onChangePreviewScenario,
}: StatusHeaderBannerProps) {
  const { locale, t } = useLocale();
  const isHealthy = data.overall_status === "healthy" && !data.drift_detected;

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
            className={`inline-flex items-center gap-1.5 rounded-full border px-3 py-1.5 text-xs font-semibold ${
              sourceMode === "live"
                ? "border-emerald-500/35 bg-emerald-500/10 text-emerald-300"
                : "border-sky-500/35 bg-sky-500/10 text-sky-300"
            }`}
          >
            {sourceMode === "live" ? (
              <Radio className="h-3.5 w-3.5 text-emerald-400" aria-hidden="true" />
            ) : (
              <WifiOff className="h-3.5 w-3.5 text-sky-400" aria-hidden="true" />
            )}
            <span>
              {sourceMode === "live"
                ? t.statusPage.liveSourceBadge
                : t.statusPage.demoSourceBadge}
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
          isHealthy
            ? "border-emerald-500/35 bg-emerald-500/10 text-emerald-200"
            : "border-amber-500/40 bg-amber-500/10 text-amber-200"
        }`}
      >
        <div className="flex items-center gap-2.5 text-sm font-bold">
          {isHealthy ? (
            <CheckCircle2 className="h-5 w-5 shrink-0 text-emerald-400" aria-hidden="true" />
          ) : (
            <ShieldAlert className="h-5 w-5 shrink-0 text-amber-400" aria-hidden="true" />
          )}
          <span>
            {isHealthy ? t.statusPage.overallHealthy : t.statusPage.overallDegraded}
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-4 font-mono text-xs opacity-90">
          {latencyMs !== null && sourceMode === "live" && (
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
      </div>

      {/* Offline Preview Notice & Scenario Switcher */}
      {sourceMode === "preview" && (
        <div className="flex flex-wrap items-center justify-between gap-3 rounded-2xl border border-sky-500/30 bg-sky-500/10 px-4 py-3 text-xs text-sky-200">
          <p className="max-w-3xl leading-relaxed">{t.statusPage.demoBanner}</p>
          <div className="flex items-center gap-2">
            <span className="text-[11px] font-semibold text-sky-300/80">
              {t.statusPage.scenarioLabel}:
            </span>
            <div className="inline-flex rounded-lg border border-sky-500/30 bg-slate-950/70 p-0.5">
              <button
                type="button"
                onClick={() => onChangePreviewScenario("healthy")}
                className={`cursor-pointer rounded-md px-2.5 py-1 text-[11px] font-semibold transition-colors ${
                  previewScenario === "healthy"
                    ? "bg-emerald-500/20 text-emerald-300"
                    : "text-slate-400 hover:text-slate-200"
                }`}
              >
                {t.statusPage.scenarioHealthy}
              </button>
              <button
                type="button"
                onClick={() => onChangePreviewScenario("drift_alert")}
                className={`cursor-pointer rounded-md px-2.5 py-1 text-[11px] font-semibold transition-colors ${
                  previewScenario === "drift_alert"
                    ? "bg-amber-500/20 text-amber-300"
                    : "text-slate-400 hover:text-slate-200"
                }`}
              >
                {t.statusPage.scenarioDrift}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
