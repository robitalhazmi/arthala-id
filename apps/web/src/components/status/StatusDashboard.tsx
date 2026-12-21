"use client";

import { useEffect, useMemo, useState } from "react";

import { ObservabilityPillarsGrid } from "@/components/status/ObservabilityPillarsGrid";
import { PipelineRunsPanel } from "@/components/status/PipelineRunsPanel";
import { StatusHeaderBanner } from "@/components/status/StatusHeaderBanner";
import { arthalaApi, type HealthResponse, type SystemStatusResponse } from "@/lib/api";
import {
  buildDemoStatusSnapshot,
  DEFAULT_PREVIEW_TIMESTAMP,
  type PreviewScenario,
} from "@/lib/status/demoStatus";

const AUTO_REFRESH_INTERVAL_MS = 30_000;

export function StatusDashboard() {
  const [liveStatus, setLiveStatus] = useState<SystemStatusResponse | null>(null);
  const [liveHealth, setLiveHealth] = useState<HealthResponse | null>(null);
  const [sourceMode, setSourceMode] = useState<"live" | "preview">("preview");
  const [loading, setLoading] = useState(true);
  const [latencyMs, setLatencyMs] = useState<number | null>(null);
  const [autoRefresh, setAutoRefresh] = useState(false);
  const [previewScenario, setPreviewScenario] = useState<PreviewScenario>("healthy");
  const [refreshNonce, setRefreshNonce] = useState(0);
  const [referenceNow, setReferenceNow] = useState<Date>(() => DEFAULT_PREVIEW_TIMESTAMP);

  useEffect(() => {
    const controller = new AbortController();
    let cancelled = false;

    async function probeSystemTelemetry() {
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
        setSourceMode("live");
        setLatencyMs(elapsed);
      } else {
        setLiveStatus(null);
        setLiveHealth(null);
        setSourceMode("preview");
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
      setLoading(true);
      setRefreshNonce((n) => n + 1);
    }, AUTO_REFRESH_INTERVAL_MS);
    return () => clearInterval(timer);
  }, [autoRefresh]);

  const demoSnapshot = useMemo(
    () => buildDemoStatusSnapshot(previewScenario, referenceNow),
    [previewScenario, referenceNow],
  );

  const activeStatus =
    sourceMode === "live" && liveStatus ? liveStatus : demoSnapshot.status;
  const activeHealth =
    sourceMode === "live" && liveStatus ? liveHealth : demoSnapshot.health;

  function handleManualRefresh() {
    setLoading(true);
    setRefreshNonce((n) => n + 1);
  }

  return (
    <section className="mx-auto max-w-7xl space-y-6 px-4 py-8 sm:px-6 lg:px-8">
      <StatusHeaderBanner
        data={activeStatus}
        sourceMode={sourceMode}
        loading={loading}
        autoRefresh={autoRefresh}
        latencyMs={latencyMs}
        previewScenario={previewScenario}
        onRefresh={handleManualRefresh}
        onToggleAutoRefresh={() => setAutoRefresh((prev) => !prev)}
        onChangePreviewScenario={(scenario) => setPreviewScenario(scenario)}
      />

      <ObservabilityPillarsGrid
        status={activeStatus}
        health={activeHealth}
        referenceNow={referenceNow}
      />

      <PipelineRunsPanel
        pipelines={activeStatus.pipelines}
        referenceNow={referenceNow}
      />
    </section>
  );
}
