"use client";

import { useEffect, useState } from "react";
import { RefreshCw, WifiOff } from "lucide-react";

import { ObservabilityPillarsGrid } from "@/components/status/ObservabilityPillarsGrid";
import { PipelineRunsPanel } from "@/components/status/PipelineRunsPanel";
import { StatusHeaderBanner } from "@/components/status/StatusHeaderBanner";
import { arthalaApi, type HealthResponse, type SystemStatusResponse } from "@/lib/api";
import { getPublicConfig } from "@/lib/config";
import { useLocale } from "@/lib/i18n/LocaleProvider";

const AUTO_REFRESH_INTERVAL_MS = 30_000;

export function StatusDashboard() {
  const { t } = useLocale();
  const config = getPublicConfig();

  const [liveStatus, setLiveStatus] = useState<SystemStatusResponse | null>(null);
  const [liveHealth, setLiveHealth] = useState<HealthResponse | null>(null);
  const [fetchState, setFetchState] = useState<"loading" | "ready" | "error">("loading");
  const [loading, setLoading] = useState(true);
  const [latencyMs, setLatencyMs] = useState<number | null>(null);
  const [autoRefresh, setAutoRefresh] = useState(false);
  const [refreshNonce, setRefreshNonce] = useState(0);
  const [referenceNow, setReferenceNow] = useState<Date | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    let cancelled = false;

    async function probeSystemTelemetry() {
      setLoading(true);
      setFetchState((prev) => (prev === "error" ? "loading" : prev));
      const started = performance.now();
      const [statusRes, healthRes] = await Promise.allSettled([
        arthalaApi.getSystemStatus({ signal: controller.signal }),
        arthalaApi.getHealth({ signal: controller.signal }),
      ]);

      if (cancelled || controller.signal.aborted) {
        return;
      }

      const elapsed = Math.max(1, Math.round(performance.now() - started));
      setReferenceNow(new Date());

      if (statusRes.status === "fulfilled") {
        setLiveStatus(statusRes.value);
        setLiveHealth(healthRes.status === "fulfilled" ? healthRes.value : null);
        setFetchState("ready");
        setLatencyMs(elapsed);
      } else {
        setLiveStatus(null);
        setLiveHealth(null);
        setFetchState("error");
        setLatencyMs(null);
      }
      setLoading(false);
    }

    void probeSystemTelemetry();

    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [refreshNonce]);

  useEffect(() => {
    if (!autoRefresh) {
      return;
    }
    const timer = setInterval(() => {
      setRefreshNonce((n) => n + 1);
    }, AUTO_REFRESH_INTERVAL_MS);
    return () => clearInterval(timer);
  }, [autoRefresh]);

  function handleManualRefresh() {
    setRefreshNonce((n) => n + 1);
  }

  return (
    <section className="mx-auto max-w-7xl space-y-6 px-4 py-8 sm:px-6 lg:px-8">
      <StatusHeaderBanner
        data={liveStatus}
        fetchState={fetchState}
        loading={loading}
        autoRefresh={autoRefresh}
        latencyMs={latencyMs}
        onRefresh={handleManualRefresh}
        onToggleAutoRefresh={() => setAutoRefresh((prev) => !prev)}
      />

      {fetchState === "error" && liveStatus === null ? (
        <div
          role="alert"
          data-testid="status-error-state"
          className="rounded-2xl border border-rose-500/30 bg-[#0c1424] px-6 py-14 text-center"
        >
          <span className="mx-auto inline-flex h-12 w-12 items-center justify-center rounded-xl border border-rose-500/35 bg-rose-500/10 text-rose-400">
            <WifiOff className="h-6 w-6" aria-hidden="true" />
          </span>
          <h2 className="mt-4 text-lg font-extrabold text-white">
            {t.statusPage.unavailableTitle}
          </h2>
          <p className="mx-auto mt-2 max-w-lg text-sm leading-relaxed text-slate-400">
            {t.statusPage.unavailableBody}
          </p>
          <p className="mt-3 font-mono text-xs text-sky-300">{config.apiBaseUrl}</p>
          <button
            type="button"
            onClick={handleManualRefresh}
            disabled={loading}
            className="mt-6 inline-flex cursor-pointer items-center gap-1.5 rounded-xl bg-emerald-500 px-4 py-2.5 text-xs font-bold text-slate-950 transition-colors hover:bg-emerald-400 disabled:opacity-60"
          >
            <RefreshCw
              className={`h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`}
              aria-hidden="true"
            />
            <span>{t.screener.retryLive}</span>
          </button>
        </div>
      ) : liveStatus === null || referenceNow === null ? (
        <div
          aria-busy="true"
          data-testid="status-loading-state"
          className="space-y-4"
        >
          <div className="flex items-center gap-2 text-xs text-slate-400">
            <RefreshCw className="h-3.5 w-3.5 animate-spin text-sky-400" aria-hidden="true" />
            <span>{t.statusPage.loadingTitle}</span>
          </div>
          <div className="grid gap-4 lg:grid-cols-3">
            {Array.from({ length: 3 }).map((_, idx) => (
              <div
                key={idx}
                className="h-56 animate-pulse rounded-2xl border border-slate-800 bg-[#0c1424]"
              />
            ))}
          </div>
          <div className="grid gap-4 lg:grid-cols-2">
            {Array.from({ length: 2 }).map((_, idx) => (
              <div
                key={idx}
                className="h-48 animate-pulse rounded-2xl border border-slate-800 bg-[#0c1424]"
              />
            ))}
          </div>
        </div>
      ) : (
        <>
          <ObservabilityPillarsGrid
            status={liveStatus}
            health={liveHealth}
            referenceNow={referenceNow}
          />

          <PipelineRunsPanel
            pipelines={liveStatus.pipelines}
            referenceNow={referenceNow}
          />
        </>
      )}
    </section>
  );
}
