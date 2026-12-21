"use client";

import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  Cpu,
  Database,
  ExternalLink,
  HeartPulse,
  ShieldAlert,
  ShieldCheck,
} from "lucide-react";

import type { HealthResponse, SystemStatusResponse } from "@/lib/api/types";
import { getPublicConfig } from "@/lib/config";
import { formatDate, formatNumber } from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";
import {
  computeEtlFreshness,
  computeKafkaReplayHeartbeat,
  computeQuarantineSummary,
  formatRelativeAge,
  summarizeMlOpsHealth,
  type DriftBadgeState,
  type EtlFreshnessState,
  type KafkaHeartbeatState,
  type QuarantineHealthState,
} from "@/lib/status/telemetry";

interface ObservabilityPillarsGridProps {
  status: SystemStatusResponse;
  health: HealthResponse | null;
  referenceNow: Date;
}

function etlBadgeTone(state: EtlFreshnessState): string {
  switch (state) {
    case "fresh":
      return "border-emerald-500/35 bg-emerald-500/15 text-emerald-300";
    case "aging":
      return "border-amber-500/35 bg-amber-500/15 text-amber-300";
    case "stale":
      return "border-rose-500/35 bg-rose-500/15 text-rose-300";
    default:
      return "border-slate-700 bg-slate-800/80 text-slate-300";
  }
}

function quarantineBadgeTone(state: QuarantineHealthState): string {
  switch (state) {
    case "clean":
      return "border-emerald-500/35 bg-emerald-500/15 text-emerald-300";
    case "low":
      return "border-sky-500/35 bg-sky-500/15 text-sky-300";
    case "elevated":
      return "border-amber-500/40 bg-amber-500/15 text-amber-300";
  }
}

function kafkaBadgeTone(state: KafkaHeartbeatState): string {
  switch (state) {
    case "active":
      return "border-emerald-500/35 bg-emerald-500/15 text-emerald-300";
    case "idle":
      return "border-sky-500/35 bg-sky-500/15 text-sky-300";
    case "failed":
      return "border-rose-500/40 bg-rose-500/15 text-rose-300";
    default:
      return "border-slate-700 bg-slate-800/80 text-slate-300";
  }
}

function driftBadgeTone(state: DriftBadgeState): string {
  switch (state) {
    case "stable":
      return "border-emerald-500/40 bg-emerald-500/15 text-emerald-300";
    case "drift":
      return "border-rose-500/45 bg-rose-500/15 text-rose-300";
    default:
      return "border-slate-700 bg-slate-800/80 text-slate-300";
  }
}

export function ObservabilityPillarsGrid({
  status,
  health,
  referenceNow,
}: ObservabilityPillarsGridProps) {
  const { locale, t } = useLocale();
  const config = getPublicConfig();

  const etl = computeEtlFreshness(status, referenceNow);
  const quarantine = computeQuarantineSummary(status);
  const kafka = computeKafkaReplayHeartbeat(status, referenceNow);
  const mlops = summarizeMlOpsHealth(status, health);

  const replayWorkflowUrl = `${config.githubRepoUrl}/actions/workflows/replay_demo.yml`;
  const retrainWorkflowUrl = `${config.githubRepoUrl}/actions/workflows/ml_retrain.yml`;

  return (
    <div className="space-y-4">
      {/* Row 1: ETL Freshness, Pandera Quarantine/DLQ, Kafka Replay Heartbeat */}
      <div className="grid gap-4 lg:grid-cols-3">
        {/* 1. Live ETL Freshness */}
        <article className="flex flex-col justify-between rounded-2xl border border-slate-800 bg-[#0c1424] p-5">
          <div>
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                <Database className="h-4 w-4 shrink-0 text-emerald-400" aria-hidden="true" />
                <h2 className="text-sm font-bold text-white">{t.statusPage.etl.title}</h2>
              </div>
              <span
                className={`inline-flex shrink-0 items-center whitespace-nowrap rounded-full border px-2.5 py-0.5 text-[11px] font-semibold ${etlBadgeTone(etl.state)}`}
              >
                {t.statusPage.etl.states[etl.state]}
              </span>
            </div>
            <p className="mt-1 text-xs text-slate-400">{t.statusPage.etl.subtitle}</p>

            <div className="mt-4 flex items-baseline justify-between gap-3">
              <div>
                <p className="text-[11px] text-slate-400">{t.statusPage.etl.screenerAsOf}</p>
                <p className="mt-0.5 font-mono text-xl font-extrabold text-white">
                  {formatDate(etl.latestScreenerAsOf, locale)}
                </p>
              </div>
              <div className="text-right">
                <p className="text-[11px] text-slate-400">{t.statusPage.etl.issuersTracked}</p>
                <p className="mt-0.5 font-mono text-xl font-extrabold text-emerald-300 tabular-nums">
                  {formatNumber(status.tickers_tracked, locale, 0)}
                </p>
              </div>
            </div>
          </div>

          <dl className="mt-4 space-y-2 border-t border-slate-800/80 pt-3 text-xs">
            <div className="flex items-center justify-between gap-2">
              <dt className="text-slate-400">{t.statusPage.etl.lastSyncRun}</dt>
              <dd className="font-mono text-slate-200">
                {formatRelativeAge(etl.lastRunAt, locale, referenceNow)}
              </dd>
            </div>
            <div className="flex items-center justify-between gap-2">
              <dt className="text-slate-400">{t.statusPage.etl.rowsProcessed}</dt>
              <dd className="font-mono text-slate-200 tabular-nums">
                {formatNumber(etl.totalEtlRowsProcessed, locale, 0)}
              </dd>
            </div>
            <div className="flex items-center justify-between gap-2">
              <dt className="text-slate-400">{t.statusPage.etl.databaseLabel}</dt>
              <dd
                className={`font-mono font-semibold ${
                  status.database_ok ? "text-emerald-300" : "text-rose-300"
                }`}
              >
                {status.database_ok ? t.statusPage.databaseOk : t.statusPage.databaseDown}
              </dd>
            </div>
          </dl>
        </article>

        {/* 2. Pandera Quarantine / DLQ */}
        <article className="flex flex-col justify-between rounded-2xl border border-slate-800 bg-[#0c1424] p-5">
          <div>
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                {quarantine.state === "clean" ? (
                  <ShieldCheck className="h-4 w-4 shrink-0 text-emerald-400" aria-hidden="true" />
                ) : (
                  <ShieldAlert className="h-4 w-4 shrink-0 text-amber-400" aria-hidden="true" />
                )}
                <h2 className="text-sm font-bold text-white">
                  {t.statusPage.quarantine.title}
                </h2>
              </div>
              <span
                className={`inline-flex shrink-0 items-center whitespace-nowrap rounded-full border px-2.5 py-0.5 text-[11px] font-semibold ${quarantineBadgeTone(quarantine.state)}`}
              >
                {t.statusPage.quarantine.states[quarantine.state]}
              </span>
            </div>
            <p className="mt-1 text-xs text-slate-400">{t.statusPage.quarantine.subtitle}</p>

            <div className="mt-4 flex items-baseline justify-between gap-3">
              <div>
                <p className="text-[11px] text-slate-400">
                  {t.statusPage.quarantine.recentRowsLabel}
                </p>
                <p className="mt-0.5 font-mono text-2xl font-extrabold text-white tabular-nums">
                  {formatNumber(quarantine.recentQuarantinedRows, locale, 0)}
                </p>
              </div>
              <div className="text-right">
                <p className="text-[11px] text-slate-400">{t.statusPage.quarantine.rateLabel}</p>
                <p
                  className={`mt-0.5 font-mono text-lg font-bold tabular-nums ${
                    quarantine.state === "elevated"
                      ? "text-amber-300"
                      : quarantine.state === "low"
                        ? "text-sky-300"
                        : "text-emerald-300"
                  }`}
                >
                  {formatNumber(quarantine.quarantineRatePct, locale, 2)}%
                </p>
              </div>
            </div>
          </div>

          <div className="mt-4 space-y-2 border-t border-slate-800/80 pt-3 text-xs">
            <div className="flex items-center justify-between gap-2">
              <span className="text-slate-400">
                {t.statusPage.quarantine.affectedSourcesLabel}
              </span>
              {quarantine.affectedPipelines.length === 0 ? (
                <span className="font-medium text-emerald-300">
                  {t.statusPage.quarantine.noneAffected}
                </span>
              ) : (
                <div className="flex flex-wrap justify-end gap-1">
                  {quarantine.affectedPipelines.map((run) => (
                    <span
                      key={run.run_id}
                      className="rounded-md border border-amber-500/30 bg-amber-500/10 px-1.5 py-0.5 font-mono text-[10px] text-amber-200"
                    >
                      {run.pipeline_name} ({run.rows_quarantined})
                    </span>
                  ))}
                </div>
              )}
            </div>
            <div className="space-y-1">
              <span className="block text-slate-400">{t.statusPage.quarantine.dlqPathLabel}</span>
              <code className="block truncate rounded-md bg-slate-950/70 px-2 py-1 font-mono text-[11px] text-slate-300">
                quarantine/{"{source}"}/dt=YYYY-MM-DD/
              </code>
            </div>
          </div>
        </article>

        {/* 3. Kafka Replay Heartbeat */}
        <article className="flex flex-col justify-between rounded-2xl border border-slate-800 bg-[#0c1424] p-5">
          <div>
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                <HeartPulse
                  className={`h-4 w-4 shrink-0 ${
                    kafka.state === "active"
                      ? "text-emerald-400"
                      : kafka.state === "failed"
                        ? "text-rose-400"
                        : "text-sky-400"
                  }`}
                  aria-hidden="true"
                />
                <h2 className="text-sm font-bold text-white">{t.statusPage.kafka.title}</h2>
              </div>
              <span
                className={`inline-flex shrink-0 items-center gap-1.5 whitespace-nowrap rounded-full border px-2.5 py-0.5 text-[11px] font-semibold ${kafkaBadgeTone(kafka.state)}`}
              >
                {kafka.state === "active" && (
                  <span
                    className="h-1.5 w-1.5 rounded-full bg-emerald-400"
                    aria-hidden="true"
                  />
                )}
                <span>{t.statusPage.kafka.states[kafka.state]}</span>
              </span>
            </div>
            <p className="mt-1 text-xs text-slate-400">{t.statusPage.kafka.subtitle}</p>

            <div className="mt-4 grid grid-cols-2 gap-3">
              <div className="rounded-xl border border-slate-800/80 bg-slate-950/60 px-3 py-2">
                <p className="text-[11px] text-slate-400">
                  {t.statusPage.kafka.ticksPublished}
                </p>
                <p className="mt-0.5 font-mono text-lg font-extrabold text-white tabular-nums">
                  {kafka.ticksPublished !== null
                    ? formatNumber(kafka.ticksPublished, locale, 0)
                    : formatNumber(kafka.totalEventsPublished, locale, 0)}
                </p>
              </div>
              <div className="rounded-xl border border-slate-800/80 bg-slate-950/60 px-3 py-2">
                <p className="text-[11px] text-slate-400">
                  {t.statusPage.kafka.disclosuresPublished}
                </p>
                <p className="mt-0.5 font-mono text-lg font-extrabold text-sky-300 tabular-nums">
                  {kafka.disclosuresPublished !== null
                    ? formatNumber(kafka.disclosuresPublished, locale, 0)
                    : "—"}
                </p>
              </div>
            </div>
          </div>

          <div className="mt-4 space-y-2 border-t border-slate-800/80 pt-3 text-xs">
            <div className="flex items-center justify-between gap-2">
              <span className="text-slate-400">{t.statusPage.kafka.lastHeartbeat}</span>
              <span className="font-mono text-slate-200">
                {formatRelativeAge(kafka.lastHeartbeatAt, locale, referenceNow)}
              </span>
            </div>
            <div className="flex items-center justify-between gap-2">
              <span className="text-slate-400">{t.statusPage.kafka.topicsLabel}</span>
              <code className="truncate font-mono text-[11px] text-slate-300">
                idx.ticks.raw • idx.disclosures.raw
              </code>
            </div>
            <a
              href={replayWorkflowUrl}
              target="_blank"
              rel="noreferrer"
              className="mt-1 inline-flex items-center gap-1.5 text-xs font-semibold text-sky-400 transition-colors hover:text-sky-300"
            >
              <span>{t.statusPage.kafka.triggerWorkflowCta}</span>
              <ExternalLink className="h-3 w-3" aria-hidden="true" />
            </a>
          </div>
        </article>
      </div>

      {/* Row 2: MLflow Model Registry & Evidently AI Drift Monitor */}
      <div className="grid gap-4 lg:grid-cols-2">
        {/* 4. MLflow Model Registry & Inference */}
        <article className="flex flex-col justify-between rounded-2xl border border-slate-800 bg-[#0c1424] p-5">
          <div>
            <div className="flex flex-wrap items-start justify-between gap-2">
              <div className="flex items-center gap-2">
                <Cpu className="h-4 w-4 text-sky-400" aria-hidden="true" />
                <div>
                  <h2 className="text-sm font-bold text-white">
                    {t.statusPage.mlflow.title}
                  </h2>
                  <p className="text-xs text-slate-400">{t.statusPage.mlflow.subtitle}</p>
                </div>
              </div>

              <span
                className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-[11px] font-semibold ${
                  mlops.mlModelLoaded === true
                    ? "border-emerald-500/35 bg-emerald-500/15 text-emerald-300"
                    : mlops.mlModelLoaded === false
                      ? "border-amber-500/35 bg-amber-500/15 text-amber-300"
                      : "border-slate-700 bg-slate-800/80 text-slate-300"
                }`}
              >
                {mlops.mlModelLoaded === true
                  ? t.statusPage.mlflow.loadedBadge
                  : mlops.mlModelLoaded === false
                    ? t.statusPage.mlflow.fallbackBadge
                    : t.statusPage.mlflow.unknownBadge}
              </span>
            </div>

            <div className="mt-4 rounded-xl border border-slate-800/90 bg-slate-950/60 px-4 py-3">
              <p className="text-[11px] text-slate-400">
                {t.statusPage.mlflow.activeVersionLabel}
              </p>
              <p className="mt-1 truncate font-mono text-lg font-extrabold text-emerald-300">
                {mlops.activeModelVersion}
              </p>
            </div>
          </div>

          <div className="mt-4 space-y-2.5 border-t border-slate-800/80 pt-3 text-xs">
            <dl className="grid gap-2 sm:grid-cols-3">
              <div>
                <dt className="text-slate-400">{t.statusPage.mlflow.modelSourceLabel}</dt>
                <dd className="mt-0.5 truncate font-mono text-slate-200">
                  {mlops.modelSource}
                </dd>
              </div>
              <div>
                <dt className="text-slate-400">{t.statusPage.mlflow.batchScoredLabel}</dt>
                <dd className="mt-0.5 font-mono text-slate-200">
                  {mlops.batchScoreRun
                    ? formatRelativeAge(
                        mlops.batchScoreRun.finished_at ?? mlops.batchScoreRun.started_at,
                        locale,
                        referenceNow,
                      )
                    : "—"}
                </dd>
              </div>
              <div>
                <dt className="text-slate-400">{t.statusPage.mlflow.apiVersionLabel}</dt>
                <dd className="mt-0.5 font-mono text-slate-200">
                  {health ? `v${health.version}` : "—"}
                </dd>
              </div>
            </dl>

            <div className="flex flex-wrap items-center gap-4 pt-1">
              <a
                href={`${config.apiBaseUrl}/docs`}
                target="_blank"
                rel="noreferrer"
                className="inline-flex items-center gap-1.5 text-xs font-semibold text-sky-400 transition-colors hover:text-sky-300"
              >
                <span>{t.statusPage.mlflow.openApiCta}</span>
                <ExternalLink className="h-3 w-3" aria-hidden="true" />
              </a>
              <a
                href={`${config.apiBaseUrl}/metrics`}
                target="_blank"
                rel="noreferrer"
                className="inline-flex items-center gap-1.5 text-xs font-semibold text-slate-300 transition-colors hover:text-white"
              >
                <span>{t.statusPage.mlflow.metricsCta}</span>
                <ExternalLink className="h-3 w-3" aria-hidden="true" />
              </a>
            </div>
          </div>
        </article>

        {/* 5. Evidently AI Drift Monitor */}
        <article className="flex flex-col justify-between rounded-2xl border border-slate-800 bg-[#0c1424] p-5">
          <div>
            <div className="flex flex-wrap items-start justify-between gap-2">
              <div className="flex items-center gap-2">
                <Activity
                  className={`h-4 w-4 ${
                    mlops.driftState === "drift" ? "text-rose-400" : "text-emerald-400"
                  }`}
                  aria-hidden="true"
                />
                <div>
                  <h2 className="text-sm font-bold text-white">
                    {t.statusPage.evidently.title}
                  </h2>
                  <p className="text-xs text-slate-400">{t.statusPage.evidently.subtitle}</p>
                </div>
              </div>

              <span
                className={`inline-flex items-center gap-1.5 rounded-full border px-3 py-1 text-xs font-bold ${driftBadgeTone(mlops.driftState)}`}
              >
                {mlops.driftState === "drift" ? (
                  <AlertTriangle className="h-3.5 w-3.5" aria-hidden="true" />
                ) : (
                  <CheckCircle2 className="h-3.5 w-3.5" aria-hidden="true" />
                )}
                <span>{t.statusPage.evidently.states[mlops.driftState]}</span>
              </span>
            </div>

            <div className="mt-4 grid gap-3 sm:grid-cols-2">
              <div className="rounded-xl border border-slate-800/90 bg-slate-950/60 px-3.5 py-2.5">
                <p className="text-[11px] text-slate-400">
                  {t.statusPage.evidently.lastCheckLabel}
                </p>
                <p className="mt-0.5 font-mono text-sm font-bold text-white">
                  {formatRelativeAge(mlops.lastDriftCheckAt, locale, referenceNow)}
                </p>
              </div>
              <div className="rounded-xl border border-slate-800/90 bg-slate-950/60 px-3.5 py-2.5">
                <p className="text-[11px] text-slate-400">
                  {t.statusPage.evidently.watermarkLabel}
                </p>
                <p className="mt-0.5 truncate font-mono text-sm font-bold text-slate-200">
                  {mlops.driftMonitorRun?.watermark_value ?? "—"}
                </p>
              </div>
            </div>
          </div>

          <div className="mt-4 space-y-2 border-t border-slate-800/80 pt-3 text-xs">
            <div className="flex items-center justify-between gap-2">
              <span className="text-slate-400">
                {t.statusPage.evidently.issuersEvaluatedLabel}
              </span>
              <span className="font-mono text-slate-200 tabular-nums">
                {mlops.driftMonitorRun
                  ? formatNumber(mlops.driftMonitorRun.rows_processed, locale, 0)
                  : "—"}
              </span>
            </div>
            <div className="flex items-start justify-between gap-3">
              <span className="shrink-0 text-slate-400">
                {t.statusPage.evidently.retrainPolicyLabel}
              </span>
              <span
                className={`text-right font-medium ${
                  mlops.driftDetected ? "text-amber-300" : "text-slate-200"
                }`}
              >
                {mlops.driftDetected
                  ? t.statusPage.evidently.retrainPolicyDrift
                  : t.statusPage.evidently.retrainPolicyStable}
              </span>
            </div>
            <a
              href={retrainWorkflowUrl}
              target="_blank"
              rel="noreferrer"
              className="mt-1 inline-flex items-center gap-1.5 text-xs font-semibold text-sky-400 transition-colors hover:text-sky-300"
            >
              <span>{t.statusPage.evidently.workflowCta}</span>
              <ExternalLink className="h-3 w-3" aria-hidden="true" />
            </a>
          </div>
        </article>
      </div>
    </div>
  );
}
