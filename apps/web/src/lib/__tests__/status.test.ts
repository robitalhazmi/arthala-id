import { describe, expect, it } from "vitest";

import { formatDateTime } from "@/lib/format";
import { buildDemoStatusSnapshot, DEFAULT_PREVIEW_TIMESTAMP } from "@/lib/status/demoStatus";
import {
  categorizePipeline,
  computeEtlFreshness,
  computeKafkaReplayHeartbeat,
  computeQuarantineSummary,
  computeRunDurationSeconds,
  filterPipelineRuns,
  formatDuration,
  formatRelativeAge,
  parseReplayWatermark,
  summarizeMlOpsHealth,
} from "@/lib/status/telemetry";

describe("status telemetry helpers", () => {
  const fixedNow = new Date("2026-12-21T05:00:00Z");

  it("categorizes canonical Arthala ID pipeline names accurately", () => {
    expect(categorizePipeline("gold_to_neon_sync")).toBe("etl");
    expect(categorizePipeline("idx_ohlcv")).toBe("etl");
    expect(categorizePipeline("idx_financials_raw")).toBe("etl");
    expect(categorizePipeline("ml_batch_score")).toBe("mlops");
    expect(categorizePipeline("ml_drift_monitor")).toBe("mlops");
    expect(categorizePipeline("kafka_replay_producer")).toBe("streaming");
    expect(categorizePipeline("custom_audit_job")).toBe("other");
  });

  it("evaluates ETL freshness SLA states (fresh, aging, stale, unknown)", () => {
    const { status } = buildDemoStatusSnapshot("healthy", fixedNow);
    const fresh = computeEtlFreshness(status, fixedNow);
    expect(fresh.state).toBe("fresh");
    expect(fresh.primaryPipeline?.pipeline_name).toBe("gold_to_neon_sync");
    expect(fresh.ageHours).toBeLessThanOrEqual(3);

    const agingNow = new Date(fixedNow.getTime() + 100 * 3_600_000);
    expect(computeEtlFreshness(status, agingNow).state).toBe("aging");

    const staleNow = new Date(fixedNow.getTime() + 200 * 3_600_000);
    expect(computeEtlFreshness(status, staleNow).state).toBe("stale");

    const empty = computeEtlFreshness(
      { ...status, latest_screener_as_of: null, pipelines: [] },
      fixedNow,
    );
    expect(empty.state).toBe("unknown");
  });

  it("aggregates Pandera quarantine counts and classifies severity", () => {
    const healthy = buildDemoStatusSnapshot("healthy", fixedNow).status;
    const lowQ = computeQuarantineSummary(healthy);
    expect(lowQ.state).toBe("low");
    expect(lowQ.recentQuarantinedRows).toBe(2);
    expect(lowQ.affectedPipelines.map((p) => p.pipeline_name)).toEqual(["idx_financials_raw"]);

    const drift = buildDemoStatusSnapshot("drift_alert", fixedNow).status;
    const elevatedQ = computeQuarantineSummary(drift);
    expect(elevatedQ.state).toBe("elevated");
    expect(elevatedQ.recentQuarantinedRows).toBe(14);
    expect(elevatedQ.affectedPipelines).toHaveLength(2);

    const clean = computeQuarantineSummary({
      ...healthy,
      total_rows_quarantined_recent: 0,
      pipelines: healthy.pipelines.map((p) => ({ ...p, rows_quarantined: 0 })),
    });
    expect(clean.state).toBe("clean");
    expect(clean.quarantineRatePct).toBe(0);
  });

  it("parses Kafka replay producer watermarks and heartbeat states", () => {
    expect(parseReplayWatermark("2026-12-21|ticks=48|disclosures=6")).toEqual({
      replayDate: "2026-12-21",
      ticksPublished: 48,
      disclosuresPublished: 6,
    });
    expect(parseReplayWatermark(null)).toEqual({
      replayDate: null,
      ticksPublished: null,
      disclosuresPublished: null,
    });

    const healthy = buildDemoStatusSnapshot("healthy", fixedNow).status;
    const activeBeat = computeKafkaReplayHeartbeat(healthy, fixedNow);
    expect(activeBeat.state).toBe("active");
    expect(activeBeat.ticksPublished).toBe(48);
    expect(activeBeat.disclosuresPublished).toBe(6);
    expect(activeBeat.totalEventsPublished).toBe(54);

    const later = new Date(fixedNow.getTime() + 40 * 3_600_000);
    expect(computeKafkaReplayHeartbeat(healthy, later).state).toBe("idle");

    const drift = buildDemoStatusSnapshot("drift_alert", fixedNow).status;
    expect(computeKafkaReplayHeartbeat(drift, fixedNow).state).toBe("failed");

    const missing = computeKafkaReplayHeartbeat({ ...healthy, pipelines: [] }, fixedNow);
    expect(missing.state).toBe("never_run");
  });

  it("summarizes MLflow model version and Evidently drift badge state", () => {
    const healthy = buildDemoStatusSnapshot("healthy", fixedNow);
    const mlHealthy = summarizeMlOpsHealth(healthy.status, healthy.health);
    expect(mlHealthy.activeModelVersion).toBe("arthala-distress-lgbm-v3");
    expect(mlHealthy.mlModelLoaded).toBe(true);
    expect(mlHealthy.driftState).toBe("stable");
    expect(mlHealthy.batchScoreRun?.pipeline_name).toBe("ml_batch_score");

    const drift = buildDemoStatusSnapshot("drift_alert", fixedNow);
    const mlDrift = summarizeMlOpsHealth(drift.status, drift.health);
    expect(mlDrift.driftState).toBe("drift");
    expect(mlDrift.driftDetected).toBe(true);

    const unchecked = summarizeMlOpsHealth(
      {
        ...healthy.status,
        drift_detected: false,
        last_drift_check_at: null,
        pipelines: healthy.status.pipelines.filter((p) => p.pipeline_name !== "ml_drift_monitor"),
      },
      null,
    );
    expect(unchecked.driftState).toBe("unchecked");
    expect(unchecked.mlModelLoaded).toBeNull();
  });

  it("formats run durations, bilingual relative ages, and filters pipeline runs", () => {
    expect(
      computeRunDurationSeconds("2026-12-21T02:00:00Z", "2026-12-21T02:02:15Z"),
    ).toBe(135);
    expect(formatDuration(135)).toBe("2m 15s");
    expect(formatDuration(42)).toBe("42s");
    expect(formatDuration(null)).toBe("—");

    expect(formatRelativeAge("2026-12-21T04:59:30Z", "en", fixedNow)).toBe("Just now");
    expect(formatRelativeAge("2026-12-21T04:59:30Z", "id", fixedNow)).toBe("Baru saja");
    expect(formatRelativeAge("2026-12-21T04:45:00Z", "en", fixedNow)).toBe("15m ago");
    expect(formatRelativeAge("2026-12-21T04:45:00Z", "id", fixedNow)).toBe("15 mnt lalu");
    expect(formatRelativeAge("2026-12-21T02:00:00Z", "id", fixedNow)).toBe("3 jam lalu");

    const { status } = buildDemoStatusSnapshot("drift_alert", fixedNow);
    expect(filterPipelineRuns(status.pipelines, "mlops", "all")).toHaveLength(2);
    expect(filterPipelineRuns(status.pipelines, "streaming", "FAILED")).toHaveLength(1);
    expect(filterPipelineRuns(status.pipelines, "etl", "PARTIAL")).toHaveLength(1);

    expect(formatDateTime(DEFAULT_PREVIEW_TIMESTAMP.toISOString(), "en")).toContain("UTC");
    expect(formatDateTime(DEFAULT_PREVIEW_TIMESTAMP.toISOString(), "id")).toContain("UTC");
  });
});
