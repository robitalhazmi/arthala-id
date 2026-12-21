/**
 * Pure observability and telemetry helpers for the public `/status` dashboard.
 * Mirrors canonical backend `pipeline_runs.pipeline_name` values emitted by
 * `pipelines/ingestion/`, `pipelines/ml/`, and `pipelines/replay/`.
 */

import type {
  HealthResponse,
  PipelineRunStatusItem,
  SystemStatusResponse,
} from "@/lib/api/types";
import type { Locale } from "@/lib/i18n";

export type PipelineCategory = "etl" | "mlops" | "streaming" | "other";

export type PipelineCategoryFilter = "all" | "etl" | "mlops" | "streaming";

export type PipelineStatusFilter = "all" | "SUCCESS" | "PARTIAL" | "FAILED" | "RUNNING";

export type EtlFreshnessState = "fresh" | "aging" | "stale" | "unknown";

export type QuarantineHealthState = "clean" | "low" | "elevated";

export type KafkaHeartbeatState = "active" | "idle" | "failed" | "never_run";

export type DriftBadgeState = "stable" | "drift" | "unchecked";

const ETL_PIPELINE_NAMES = new Set([
  "gold_to_neon_sync",
  "idx_ohlcv",
  "idx_financials_raw",
  "idx_dividends_raw",
  "idx_disclosures_raw",
  "idx_special_monitoring",
  "daily_idx_etl",
]);

const MLOPS_PIPELINE_NAMES = new Set([
  "ml_batch_score",
  "ml_drift_monitor",
  "ml_train_promote",
  "evidently_drift_monitor",
]);

const STREAMING_PIPELINE_NAMES = new Set([
  "kafka_replay_producer",
  "kafka_replay",
  "kafka_worker",
]);

export interface EtlFreshnessSummary {
  state: EtlFreshnessState;
  latestScreenerAsOf: string | null;
  lastRunAt: string | null;
  primaryPipeline: PipelineRunStatusItem | null;
  totalEtlRowsProcessed: number;
  ageHours: number | null;
}

export interface QuarantineSummary {
  state: QuarantineHealthState;
  recentQuarantinedRows: number;
  latestRunQuarantinedRows: number;
  latestRunProcessedRows: number;
  quarantineRatePct: number;
  affectedPipelines: PipelineRunStatusItem[];
}

export interface KafkaReplayHeartbeatSummary {
  state: KafkaHeartbeatState;
  run: PipelineRunStatusItem | null;
  replayDate: string | null;
  ticksPublished: number | null;
  disclosuresPublished: number | null;
  totalEventsPublished: number;
  lastHeartbeatAt: string | null;
  ageHours: number | null;
}

export interface MlOpsSummary {
  activeModelVersion: string;
  modelSource: string;
  mlModelLoaded: boolean | null;
  driftState: DriftBadgeState;
  driftDetected: boolean;
  lastDriftCheckAt: string | null;
  batchScoreRun: PipelineRunStatusItem | null;
  driftMonitorRun: PipelineRunStatusItem | null;
}

export function categorizePipeline(pipelineName: string): PipelineCategory {
  const normalized = pipelineName.trim().toLowerCase();
  if (ETL_PIPELINE_NAMES.has(normalized) || normalized.startsWith("idx_")) {
    return "etl";
  }
  if (MLOPS_PIPELINE_NAMES.has(normalized) || normalized.startsWith("ml_")) {
    return "mlops";
  }
  if (STREAMING_PIPELINE_NAMES.has(normalized) || normalized.includes("kafka")) {
    return "streaming";
  }
  return "other";
}

function parseTimestampMs(value: string | null | undefined): number | null {
  if (!value) return null;
  const ms = Date.parse(value);
  return Number.isFinite(ms) ? ms : null;
}

function normalizePipelineStatus(status: string): string {
  return status.trim().toUpperCase();
}

export function computeRunDurationSeconds(
  startedAt: string | null | undefined,
  finishedAt: string | null | undefined,
): number | null {
  const startMs = parseTimestampMs(startedAt);
  const endMs = parseTimestampMs(finishedAt);
  if (startMs === null || endMs === null || endMs < startMs) {
    return null;
  }
  return Math.round((endMs - startMs) / 1000);
}

export function formatDuration(seconds: number | null | undefined): string {
  if (seconds === null || seconds === undefined || !Number.isFinite(seconds) || seconds < 0) {
    return "—";
  }
  if (seconds < 60) {
    return `${Math.round(seconds)}s`;
  }
  const mins = Math.floor(seconds / 60);
  const remSec = Math.round(seconds % 60);
  if (mins < 60) {
    return remSec > 0 ? `${mins}m ${remSec}s` : `${mins}m`;
  }
  const hours = Math.floor(mins / 60);
  const remMin = mins % 60;
  return remMin > 0 ? `${hours}h ${remMin}m` : `${hours}h`;
}

export function formatRelativeAge(
  isoTimestamp: string | null | undefined,
  locale: Locale,
  now: Date = new Date(),
): string {
  const tsMs = parseTimestampMs(isoTimestamp);
  if (tsMs === null) {
    return "—";
  }
  const diffSec = Math.max(0, Math.floor((now.getTime() - tsMs) / 1000));
  if (diffSec < 60) {
    return locale === "id" ? "Baru saja" : "Just now";
  }
  const diffMin = Math.floor(diffSec / 60);
  if (diffMin < 60) {
    return locale === "id" ? `${diffMin} mnt lalu` : `${diffMin}m ago`;
  }
  const diffHours = Math.floor(diffMin / 60);
  if (diffHours < 48) {
    return locale === "id" ? `${diffHours} jam lalu` : `${diffHours}h ago`;
  }
  const diffDays = Math.floor(diffHours / 24);
  return locale === "id" ? `${diffDays} hari lalu` : `${diffDays}d ago`;
}

/**
 * Evaluate Medallion ETL freshness against an IDX trading-day SLA.
 * Accounts for Fri->Mon weekends (<= 84 hours = fresh, <= 168 hours = aging).
 */
export function computeEtlFreshness(
  status: SystemStatusResponse,
  now: Date = new Date(),
): EtlFreshnessSummary {
  const etlRuns = status.pipelines.filter((run) => categorizePipeline(run.pipeline_name) === "etl");
  const primaryPipeline =
    etlRuns.find((run) => run.pipeline_name === "gold_to_neon_sync") ??
    etlRuns.find((run) => run.pipeline_name === "idx_ohlcv") ??
    etlRuns[0] ??
    null;

  const totalEtlRowsProcessed = etlRuns.reduce(
    (sum, run) => sum + Math.max(0, run.rows_processed),
    0,
  );

  const lastRunAt = primaryPipeline
    ? (primaryPipeline.finished_at ?? primaryPipeline.started_at)
    : null;

  // Prefer the latest ETL run timestamp when available; fall back to screener as_of_date.
  const referenceMs =
    parseTimestampMs(lastRunAt) ??
    (status.latest_screener_as_of
      ? parseTimestampMs(`${status.latest_screener_as_of}T11:30:00Z`)
      : null);

  if (referenceMs === null) {
    return {
      state: "unknown",
      latestScreenerAsOf: status.latest_screener_as_of,
      lastRunAt,
      primaryPipeline,
      totalEtlRowsProcessed,
      ageHours: null,
    };
  }

  const ageHours = Math.max(0, (now.getTime() - referenceMs) / 3_600_000);
  let state: EtlFreshnessState = "stale";
  if (ageHours <= 84) {
    state = "fresh";
  } else if (ageHours <= 168) {
    state = "aging";
  }

  return {
    state,
    latestScreenerAsOf: status.latest_screener_as_of,
    lastRunAt,
    primaryPipeline,
    totalEtlRowsProcessed,
    ageHours: Math.round(ageHours * 10) / 10,
  };
}

export function computeQuarantineSummary(status: SystemStatusResponse): QuarantineSummary {
  const affectedPipelines = status.pipelines.filter((run) => run.rows_quarantined > 0);
  const latestRunQuarantinedRows = affectedPipelines.reduce(
    (sum, run) => sum + Math.max(0, run.rows_quarantined),
    0,
  );
  const latestRunProcessedRows = status.pipelines.reduce(
    (sum, run) => sum + Math.max(0, run.rows_processed),
    0,
  );
  const recentQuarantinedRows = Math.max(0, status.total_rows_quarantined_recent);
  const denominator = latestRunProcessedRows + latestRunQuarantinedRows;
  const quarantineRatePct =
    denominator > 0 ? Math.round((latestRunQuarantinedRows / denominator) * 10_000) / 100 : 0;

  let state: QuarantineHealthState = "clean";
  if (recentQuarantinedRows > 10 || quarantineRatePct >= 1.0) {
    state = "elevated";
  } else if (recentQuarantinedRows > 0) {
    state = "low";
  }

  return {
    state,
    recentQuarantinedRows,
    latestRunQuarantinedRows,
    latestRunProcessedRows,
    quarantineRatePct,
    affectedPipelines,
  };
}

/**
 * Parse watermark written by `pipelines/replay/producer.py`:
 *   `<YYYY-MM-DD>|ticks=<N>|disclosures=<M>`
 */
export function parseReplayWatermark(watermark: string | null | undefined): {
  replayDate: string | null;
  ticksPublished: number | null;
  disclosuresPublished: number | null;
} {
  if (!watermark || !watermark.trim()) {
    return { replayDate: null, ticksPublished: null, disclosuresPublished: null };
  }

  const parts = watermark.split("|").map((part) => part.trim());
  const dateMatch = parts[0] && /^\d{4}-\d{2}-\d{2}$/.test(parts[0]) ? parts[0] : null;
  let ticksPublished: number | null = null;
  let disclosuresPublished: number | null = null;

  for (const part of parts) {
    const ticksMatch = /^ticks=(\d+)$/i.exec(part);
    if (ticksMatch) {
      ticksPublished = Number.parseInt(ticksMatch[1] ?? "0", 10);
    }
    const disclosuresMatch = /^disclosures=(\d+)$/i.exec(part);
    if (disclosuresMatch) {
      disclosuresPublished = Number.parseInt(disclosuresMatch[1] ?? "0", 10);
    }
  }

  return { replayDate: dateMatch, ticksPublished, disclosuresPublished };
}

export function computeKafkaReplayHeartbeat(
  status: SystemStatusResponse,
  now: Date = new Date(),
): KafkaReplayHeartbeatSummary {
  const run =
    status.pipelines.find((item) => item.pipeline_name === "kafka_replay_producer") ??
    status.pipelines.find((item) => categorizePipeline(item.pipeline_name) === "streaming") ??
    null;

  if (!run) {
    return {
      state: "never_run",
      run: null,
      replayDate: null,
      ticksPublished: null,
      disclosuresPublished: null,
      totalEventsPublished: 0,
      lastHeartbeatAt: null,
      ageHours: null,
    };
  }

  const parsed = parseReplayWatermark(run.watermark_value);
  const lastHeartbeatAt = run.finished_at ?? run.started_at;
  const lastMs = parseTimestampMs(lastHeartbeatAt);
  const ageHours =
    lastMs !== null ? Math.round(Math.max(0, (now.getTime() - lastMs) / 3_600_000) * 10) / 10 : null;

  const normalizedStatus = normalizePipelineStatus(run.status);
  let state: KafkaHeartbeatState = "idle";
  if (normalizedStatus === "FAILED") {
    state = "failed";
  } else if (normalizedStatus === "RUNNING" || (ageHours !== null && ageHours <= 24)) {
    state = "active";
  }

  return {
    state,
    run,
    replayDate: parsed.replayDate,
    ticksPublished: parsed.ticksPublished,
    disclosuresPublished: parsed.disclosuresPublished,
    totalEventsPublished: Math.max(0, run.rows_processed),
    lastHeartbeatAt,
    ageHours,
  };
}

export function summarizeMlOpsHealth(
  status: SystemStatusResponse,
  health: HealthResponse | null,
): MlOpsSummary {
  const batchScoreRun =
    status.pipelines.find((run) => run.pipeline_name === "ml_batch_score") ?? null;
  const driftMonitorRun =
    status.pipelines.find((run) => run.pipeline_name === "ml_drift_monitor") ?? null;

  let driftState: DriftBadgeState = "unchecked";
  if (status.drift_detected) {
    driftState = "drift";
  } else if (status.last_drift_check_at || driftMonitorRun !== null) {
    driftState = "stable";
  }

  return {
    activeModelVersion: status.active_model_version,
    modelSource: status.model_source,
    mlModelLoaded: health ? health.ml_model_loaded : null,
    driftState,
    driftDetected: status.drift_detected,
    lastDriftCheckAt:
      status.last_drift_check_at ??
      (driftMonitorRun ? (driftMonitorRun.finished_at ?? driftMonitorRun.started_at) : null),
    batchScoreRun,
    driftMonitorRun,
  };
}

export function filterPipelineRuns(
  pipelines: PipelineRunStatusItem[],
  category: PipelineCategoryFilter,
  statusFilter: PipelineStatusFilter,
): PipelineRunStatusItem[] {
  const categoryOrder: Record<PipelineCategory, number> = {
    etl: 0,
    mlops: 1,
    streaming: 2,
    other: 3,
  };

  return pipelines
    .filter((run) => {
      if (category !== "all" && categorizePipeline(run.pipeline_name) !== category) {
        return false;
      }
      if (statusFilter !== "all" && normalizePipelineStatus(run.status) !== statusFilter) {
        return false;
      }
      return true;
    })
    .slice()
    .sort((a, b) => {
      const catDiff =
        categoryOrder[categorizePipeline(a.pipeline_name)] -
        categoryOrder[categorizePipeline(b.pipeline_name)];
      if (catDiff !== 0) return catDiff;
      const aTime = parseTimestampMs(a.finished_at ?? a.started_at) ?? 0;
      const bTime = parseTimestampMs(b.finished_at ?? b.started_at) ?? 0;
      return bTime - aTime;
    });
}
