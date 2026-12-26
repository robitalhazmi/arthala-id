import { describe, expect, it } from "vitest";

import type { HealthResponse, SystemStatusResponse } from "@/lib/api/types";
import { formatDateTime } from "@/lib/format";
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

function makeStatusFixture(
  now: Date,
  overrides: { driftAlert?: boolean } = {},
): { status: SystemStatusResponse; health: HealthResponse } {
  const driftAlert = overrides.driftAlert ?? false;
  const isoMinusMinutes = (mins: number) =>
    new Date(now.getTime() - mins * 60_000).toISOString();

  const status: SystemStatusResponse = {
    product: "Arthala ID",
    author: "Robit Al Hazmi",
    overall_status: driftAlert ? "degraded" : "healthy",
    database_ok: true,
    active_model_version: "arthala-distress-lgbm-v2",
    model_source: "s3_bundle",
    tickers_tracked: 8,
    latest_screener_as_of: "2026-12-21",
    total_rows_quarantined_recent: driftAlert ? 14 : 2,
    drift_detected: driftAlert,
    last_drift_check_at: isoMinusMinutes(45),
    pipelines: [
      {
        run_id: "etl-sync-1",
        pipeline_name: "gold_to_neon_sync",
        status: "SUCCESS",
        started_at: isoMinusMinutes(120),
        finished_at: isoMinusMinutes(118),
        rows_processed: 420,
        rows_quarantined: 0,
        drift_detected: false,
        watermark_value: "2026-12-21",
      },
      {
        run_id: "etl-fin-1",
        pipeline_name: "idx_financials_raw",
        status: driftAlert ? "PARTIAL" : "SUCCESS",
        started_at: isoMinusMinutes(125),
        finished_at: isoMinusMinutes(122),
        rows_processed: 64,
        rows_quarantined: driftAlert ? 8 : 2,
        drift_detected: false,
        watermark_value: "2026-12-21",
      },
      {
        run_id: "etl-ohlcv-1",
        pipeline_name: "idx_ohlcv",
        status: "SUCCESS",
        started_at: isoMinusMinutes(130),
        finished_at: isoMinusMinutes(128),
        rows_processed: 200,
        rows_quarantined: driftAlert ? 6 : 0,
        drift_detected: false,
        watermark_value: "2026-12-21",
      },
      {
        run_id: "ml-score-1",
        pipeline_name: "ml_batch_score",
        status: "SUCCESS",
        started_at: isoMinusMinutes(90),
        finished_at: isoMinusMinutes(89),
        rows_processed: 8,
        rows_quarantined: 0,
        drift_detected: false,
        watermark_value: "arthala-distress-lgbm-v2",
      },
      {
        run_id: "ml-drift-1",
        pipeline_name: "ml_drift_monitor",
        status: "SUCCESS",
        started_at: isoMinusMinutes(47),
        finished_at: isoMinusMinutes(45),
        rows_processed: 8,
        rows_quarantined: 0,
        drift_detected: driftAlert,
        watermark_value: driftAlert ? "drift_share=0.38" : "drift_share=0.04",
      },
      {
        run_id: "kafka-replay-1",
        pipeline_name: "kafka_replay_producer",
        status: driftAlert ? "FAILED" : "SUCCESS",
        started_at: isoMinusMinutes(20),
        finished_at: isoMinusMinutes(15),
        rows_processed: 54,
        rows_quarantined: 0,
        drift_detected: false,
        watermark_value: "2026-12-21|ticks=48|disclosures=6",
      },
    ],
    checked_at_utc: now.toISOString(),
  };

  const health: HealthResponse = {
    status: "ok",
    service: "arthala-api",
    product: "Arthala ID",
    author: "Robit Al Hazmi",
    version: "0.1.0",
    database: "ok",
    ml_model_loaded: true,
    active_model_version: "arthala-distress-lgbm-v2",
    model_source: "s3_bundle",
    timestamp_utc: now.toISOString(),
  };

  return { status, health };
}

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
    const { status } = makeStatusFixture(fixedNow);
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
    const healthy = makeStatusFixture(fixedNow).status;
    const lowQ = computeQuarantineSummary(healthy);
    expect(lowQ.state).toBe("low");
    expect(lowQ.recentQuarantinedRows).toBe(2);
    expect(lowQ.affectedPipelines.map((p) => p.pipeline_name)).toEqual(["idx_financials_raw"]);

    const drift = makeStatusFixture(fixedNow, { driftAlert: true }).status;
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

    const healthy = makeStatusFixture(fixedNow).status;
    const activeBeat = computeKafkaReplayHeartbeat(healthy, fixedNow);
    expect(activeBeat.state).toBe("active");
    expect(activeBeat.ticksPublished).toBe(48);
    expect(activeBeat.disclosuresPublished).toBe(6);
    expect(activeBeat.totalEventsPublished).toBe(54);

    const later = new Date(fixedNow.getTime() + 40 * 3_600_000);
    expect(computeKafkaReplayHeartbeat(healthy, later).state).toBe("idle");

    const drift = makeStatusFixture(fixedNow, { driftAlert: true }).status;
    expect(computeKafkaReplayHeartbeat(drift, fixedNow).state).toBe("failed");

    const missing = computeKafkaReplayHeartbeat({ ...healthy, pipelines: [] }, fixedNow);
    expect(missing.state).toBe("never_run");
  });

  it("summarizes MLflow model version and Evidently drift badge state", () => {
    const healthy = makeStatusFixture(fixedNow);
    const mlHealthy = summarizeMlOpsHealth(healthy.status, healthy.health);
    expect(mlHealthy.activeModelVersion).toBe("arthala-distress-lgbm-v2");
    expect(mlHealthy.mlModelLoaded).toBe(true);
    expect(mlHealthy.driftState).toBe("stable");
    expect(mlHealthy.batchScoreRun?.pipeline_name).toBe("ml_batch_score");

    const drift = makeStatusFixture(fixedNow, { driftAlert: true });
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

    const { status } = makeStatusFixture(fixedNow, { driftAlert: true });
    expect(filterPipelineRuns(status.pipelines, "mlops", "all")).toHaveLength(2);
    expect(filterPipelineRuns(status.pipelines, "streaming", "FAILED")).toHaveLength(1);
    expect(filterPipelineRuns(status.pipelines, "etl", "PARTIAL")).toHaveLength(1);

    expect(formatDateTime(fixedNow.toISOString(), "en")).toContain("UTC");
    expect(formatDateTime(fixedNow.toISOString(), "id")).toContain("UTC");
  });
});
