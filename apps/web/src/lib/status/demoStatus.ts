/**
 * Deterministic offline preview snapshots for `/status` when `arthala-api`
 * is not reachable locally. Uses canonical backend `pipeline_name` values.
 */

import type { HealthResponse, SystemStatusResponse } from "@/lib/api/types";

export type PreviewScenario = "healthy" | "drift_alert";

/**
 * Deterministic SSR/hydration baseline timestamp so static prerender and initial
 * client hydration always match byte-for-byte before the live probe runs.
 */
export const DEFAULT_PREVIEW_TIMESTAMP = new Date("2026-12-21T05:00:00Z");

function isoHoursAgo(now: Date, hours: number, minusMinutes = 0): string {
  const ms = now.getTime() - hours * 3_600_000 - minusMinutes * 60_000;
  return new Date(ms).toISOString();
}

function isoDateDaysAgo(now: Date, days: number): string {
  const ms = now.getTime() - days * 86_400_000;
  return new Date(ms).toISOString().slice(0, 10);
}

export function buildDemoStatusSnapshot(
  scenario: PreviewScenario = "healthy",
  now: Date = new Date(),
): { status: SystemStatusResponse; health: HealthResponse } {
  const latestTradingDate = isoDateDaysAgo(now, 0);
  const isDriftScenario = scenario === "drift_alert";

  const health: HealthResponse = {
    status: isDriftScenario ? "degraded" : "ok",
    service: "arthala-api",
    product: "Arthala ID",
    author: "Robit Al Hazmi",
    version: "0.1.0",
    database: "ok",
    ml_model_loaded: true,
    active_model_version: "arthala-distress-lgbm-v3",
    model_source: "mlflow_production",
    timestamp_utc: now.toISOString(),
  };

  const status: SystemStatusResponse = {
    overall_status: isDriftScenario ? "degraded" : "healthy",
    product: "Arthala ID",
    author: "Robit Al Hazmi",
    checked_at_utc: now.toISOString(),
    database_ok: true,
    tickers_tracked: 45,
    latest_screener_as_of: latestTradingDate,
    active_model_version: "arthala-distress-lgbm-v3",
    model_source: "mlflow_production",
    drift_detected: isDriftScenario,
    last_drift_check_at: isoHoursAgo(now, 4, 15),
    total_rows_quarantined_recent: isDriftScenario ? 14 : 2,
    pipelines: [
      {
        run_id: "demo-sync-001",
        pipeline_name: "gold_to_neon_sync",
        status: "SUCCESS",
        rows_processed: 45,
        rows_quarantined: 0,
        watermark_value: latestTradingDate,
        drift_detected: false,
        started_at: isoHoursAgo(now, 2, 18),
        finished_at: isoHoursAgo(now, 2, 17),
      },
      {
        run_id: "demo-ohlcv-002",
        pipeline_name: "idx_ohlcv",
        status: "SUCCESS",
        rows_processed: 2250,
        rows_quarantined: 0,
        watermark_value: latestTradingDate,
        drift_detected: false,
        started_at: isoHoursAgo(now, 2, 30),
        finished_at: isoHoursAgo(now, 2, 28),
      },
      {
        run_id: "demo-fin-003",
        pipeline_name: "idx_financials_raw",
        status: isDriftScenario ? "PARTIAL" : "SUCCESS",
        rows_processed: 360,
        rows_quarantined: isDriftScenario ? 12 : 2,
        watermark_value: "2026Q3",
        drift_detected: false,
        started_at: isoHoursAgo(now, 2, 27),
        finished_at: isoHoursAgo(now, 2, 24),
      },
      {
        run_id: "demo-div-004",
        pipeline_name: "idx_dividends_raw",
        status: "SUCCESS",
        rows_processed: 128,
        rows_quarantined: 0,
        watermark_value: latestTradingDate,
        drift_detected: false,
        started_at: isoHoursAgo(now, 2, 23),
        finished_at: isoHoursAgo(now, 2, 22),
      },
      {
        run_id: "demo-disc-005",
        pipeline_name: "idx_disclosures_raw",
        status: "SUCCESS",
        rows_processed: 34,
        rows_quarantined: isDriftScenario ? 2 : 0,
        watermark_value: latestTradingDate,
        drift_detected: false,
        started_at: isoHoursAgo(now, 2, 22),
        finished_at: isoHoursAgo(now, 2, 21),
      },
      {
        run_id: "demo-fca-006",
        pipeline_name: "idx_special_monitoring",
        status: "SUCCESS",
        rows_processed: 45,
        rows_quarantined: 0,
        watermark_value: latestTradingDate,
        drift_detected: false,
        started_at: isoHoursAgo(now, 2, 21),
        finished_at: isoHoursAgo(now, 2, 20),
      },
      {
        run_id: "demo-score-007",
        pipeline_name: "ml_batch_score",
        status: "SUCCESS",
        rows_processed: 45,
        rows_quarantined: 0,
        watermark_value: `${latestTradingDate}|arthala-distress-lgbm-v3`,
        drift_detected: false,
        started_at: isoHoursAgo(now, 2, 16),
        finished_at: isoHoursAgo(now, 2, 15),
      },
      {
        run_id: "demo-drift-008",
        pipeline_name: "ml_drift_monitor",
        status: isDriftScenario ? "PARTIAL" : "SUCCESS",
        rows_processed: 45,
        rows_quarantined: 0,
        watermark_value: isDriftScenario ? "share=0.38|issue=#42" : "share=0.05|ok",
        drift_detected: isDriftScenario,
        started_at: isoHoursAgo(now, 4, 17),
        finished_at: isoHoursAgo(now, 4, 15),
      },
      {
        run_id: "demo-kafka-009",
        pipeline_name: "kafka_replay_producer",
        status: isDriftScenario ? "FAILED" : "SUCCESS",
        rows_processed: 54,
        rows_quarantined: 0,
        watermark_value: `${latestTradingDate}|ticks=48|disclosures=6`,
        drift_detected: false,
        started_at: isoHoursAgo(now, 1, 10),
        finished_at: isoHoursAgo(now, 1, 8),
      },
    ],
  };

  return { status, health };
}
