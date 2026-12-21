"use client";

import { useMemo, useState } from "react";
import { AlertTriangle, CheckCircle2, Layers } from "lucide-react";

import type { PipelineRunStatusItem } from "@/lib/api/types";
import { formatNumber } from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";
import {
  categorizePipeline,
  computeRunDurationSeconds,
  filterPipelineRuns,
  formatDuration,
  formatRelativeAge,
  type PipelineCategory,
  type PipelineCategoryFilter,
  type PipelineStatusFilter,
} from "@/lib/status/telemetry";

interface PipelineRunsPanelProps {
  pipelines: PipelineRunStatusItem[];
  referenceNow: Date;
}

const CATEGORY_TABS: PipelineCategoryFilter[] = ["all", "etl", "mlops", "streaming"];
const STATUS_FILTERS: PipelineStatusFilter[] = [
  "all",
  "SUCCESS",
  "PARTIAL",
  "FAILED",
  "RUNNING",
];

function statusPillClasses(status: string): string {
  switch (status.trim().toUpperCase()) {
    case "SUCCESS":
      return "border-emerald-500/35 bg-emerald-500/15 text-emerald-300";
    case "PARTIAL":
      return "border-amber-500/40 bg-amber-500/15 text-amber-300";
    case "FAILED":
      return "border-rose-500/45 bg-rose-500/15 text-rose-300";
    case "RUNNING":
      return "border-sky-500/40 bg-sky-500/15 text-sky-300";
    default:
      return "border-slate-700 bg-slate-800/80 text-slate-300";
  }
}

function categoryBadgeClasses(category: PipelineCategory): string {
  switch (category) {
    case "etl":
      return "border-emerald-500/25 bg-emerald-500/10 text-emerald-300";
    case "mlops":
      return "border-violet-500/25 bg-violet-500/10 text-violet-300";
    case "streaming":
      return "border-sky-500/25 bg-sky-500/10 text-sky-300";
    default:
      return "border-slate-700 bg-slate-800/70 text-slate-300";
  }
}

export function PipelineRunsPanel({ pipelines, referenceNow }: PipelineRunsPanelProps) {
  const { locale, t } = useLocale();
  const [category, setCategory] = useState<PipelineCategoryFilter>("all");
  const [statusFilter, setStatusFilter] = useState<PipelineStatusFilter>("all");

  const filtered = useMemo(
    () => filterPipelineRuns(pipelines, category, statusFilter),
    [pipelines, category, statusFilter],
  );

  const statusLabel = (rawStatus: string): string => {
    const normalized = rawStatus.trim().toUpperCase();
    if (
      normalized === "SUCCESS" ||
      normalized === "PARTIAL" ||
      normalized === "FAILED" ||
      normalized === "RUNNING"
    ) {
      return t.statusPage.statusFilters[normalized];
    }
    return rawStatus;
  };

  return (
    <section className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5 sm:p-6">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div>
          <div className="flex items-center gap-2">
            <Layers className="h-4 w-4 text-sky-400" aria-hidden="true" />
            <h2 className="text-base font-bold text-white">
              {t.statusPage.pipelinesTitle}
            </h2>
          </div>
          <p className="mt-1 text-xs text-slate-400">{t.statusPage.pipelinesSubtitle}</p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          {/* Category Tabs */}
          <div className="inline-flex flex-wrap rounded-xl border border-slate-800 bg-slate-950/70 p-0.5">
            {CATEGORY_TABS.map((cat) => (
              <button
                key={cat}
                type="button"
                onClick={() => setCategory(cat)}
                className={`cursor-pointer rounded-lg px-2.5 py-1 text-xs font-semibold transition-colors ${
                  category === cat
                    ? "bg-sky-500/20 text-sky-300"
                    : "text-slate-400 hover:text-slate-200"
                }`}
              >
                {t.statusPage.categories[cat]}
              </button>
            ))}
          </div>

          {/* Status Select */}
          <select
            aria-label={t.statusPage.columns.status}
            value={statusFilter}
            onChange={(e) => setStatusFilter(e.target.value as PipelineStatusFilter)}
            className="rounded-xl border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs font-semibold text-slate-200 focus:border-sky-500 focus:outline-none"
          >
            {STATUS_FILTERS.map((st) => (
              <option key={st} value={st}>
                {t.statusPage.statusFilters[st]}
              </option>
            ))}
          </select>
        </div>
      </div>

      {filtered.length === 0 ? (
        <p className="mt-6 rounded-xl border border-dashed border-slate-800 px-4 py-8 text-center text-sm text-slate-400">
          {t.statusPage.pipelinesEmpty}
        </p>
      ) : (
        <>
          {/* Desktop Table */}
          <div className="mt-5 hidden overflow-x-auto md:block">
            <table className="w-full text-left text-xs">
              <thead>
                <tr className="border-b border-slate-800 text-[11px] font-semibold tracking-wider text-slate-400 uppercase">
                  <th className="py-2.5 pr-3">{t.statusPage.columns.pipeline}</th>
                  <th className="px-2 py-2.5">{t.statusPage.columns.layer}</th>
                  <th className="px-2 py-2.5">{t.statusPage.columns.status}</th>
                  <th className="px-2 py-2.5 text-right">{t.statusPage.columns.processed}</th>
                  <th className="px-2 py-2.5 text-right">
                    {t.statusPage.columns.quarantined}
                  </th>
                  <th className="px-2 py-2.5 text-right">{t.statusPage.columns.duration}</th>
                  <th className="px-2 py-2.5">{t.statusPage.columns.drift}</th>
                  <th className="px-2 py-2.5">{t.statusPage.columns.watermark}</th>
                  <th className="py-2.5 pl-2 text-right">{t.statusPage.columns.finished}</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70">
                {filtered.map((run) => {
                  const cat = categorizePipeline(run.pipeline_name);
                  const duration = formatDuration(
                    computeRunDurationSeconds(run.started_at, run.finished_at),
                  );
                  return (
                    <tr
                      key={run.run_id}
                      className="transition-colors hover:bg-slate-900/50"
                    >
                      <td className="py-3 pr-3 font-mono font-semibold text-white">
                        {run.pipeline_name}
                      </td>
                      <td className="px-2 py-3">
                        <span
                          className={`inline-flex rounded-md border px-2 py-0.5 text-[10px] font-semibold ${categoryBadgeClasses(cat)}`}
                        >
                          {t.statusPage.categories[cat]}
                        </span>
                      </td>
                      <td className="px-2 py-3">
                        <span
                          className={`inline-flex rounded-full border px-2 py-0.5 font-mono text-[10px] font-bold uppercase ${statusPillClasses(run.status)}`}
                        >
                          {statusLabel(run.status)}
                        </span>
                      </td>
                      <td className="px-2 py-3 text-right font-mono text-slate-200 tabular-nums">
                        {formatNumber(run.rows_processed, locale, 0)}
                      </td>
                      <td
                        className={`px-2 py-3 text-right font-mono tabular-nums ${
                          run.rows_quarantined > 0
                            ? "font-bold text-amber-300"
                            : "text-slate-400"
                        }`}
                      >
                        {formatNumber(run.rows_quarantined, locale, 0)}
                      </td>
                      <td className="px-2 py-3 text-right font-mono text-slate-300 tabular-nums">
                        {duration}
                      </td>
                      <td className="px-2 py-3">
                        {run.drift_detected ? (
                          <span className="inline-flex items-center gap-1 rounded-full border border-rose-500/40 bg-rose-500/15 px-2 py-0.5 text-[10px] font-semibold text-rose-300">
                            <AlertTriangle className="h-3 w-3" aria-hidden="true" />
                            <span>{t.common.driftDetected}</span>
                          </span>
                        ) : (
                          <span className="inline-flex items-center gap-1 text-[11px] text-emerald-400/90">
                            <CheckCircle2 className="h-3 w-3" aria-hidden="true" />
                            <span>{t.common.driftClean}</span>
                          </span>
                        )}
                      </td>
                      <td
                        className="max-w-[180px] truncate px-2 py-3 font-mono text-slate-400"
                        title={run.watermark_value ?? undefined}
                      >
                        {run.watermark_value ?? "—"}
                      </td>
                      <td className="py-3 pl-2 text-right font-mono text-slate-300">
                        {formatRelativeAge(
                          run.finished_at ?? run.started_at,
                          locale,
                          referenceNow,
                        )}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>

          {/* Mobile Cards */}
          <div className="mt-4 space-y-3 md:hidden">
            {filtered.map((run) => {
              const cat = categorizePipeline(run.pipeline_name);
              const duration = formatDuration(
                computeRunDurationSeconds(run.started_at, run.finished_at),
              );
              return (
                <article
                  key={run.run_id}
                  className="rounded-xl border border-slate-800 bg-slate-950/60 p-4 text-xs"
                >
                  <div className="flex items-start justify-between gap-2">
                    <div className="min-w-0">
                      <p className="truncate font-mono text-sm font-bold text-white">
                        {run.pipeline_name}
                      </p>
                      <span
                        className={`mt-1 inline-flex rounded-md border px-2 py-0.5 text-[10px] font-semibold ${categoryBadgeClasses(cat)}`}
                      >
                        {t.statusPage.categories[cat]}
                      </span>
                    </div>
                    <span
                      className={`shrink-0 rounded-full border px-2 py-0.5 font-mono text-[10px] font-bold uppercase ${statusPillClasses(run.status)}`}
                    >
                      {statusLabel(run.status)}
                    </span>
                  </div>

                  <dl className="mt-3 grid grid-cols-3 gap-2 border-t border-slate-800/80 pt-3">
                    <div>
                      <dt className="text-[10px] text-slate-400">
                        {t.statusPage.columns.processed}
                      </dt>
                      <dd className="mt-0.5 font-mono font-semibold text-slate-200 tabular-nums">
                        {formatNumber(run.rows_processed, locale, 0)}
                      </dd>
                    </div>
                    <div>
                      <dt className="text-[10px] text-slate-400">
                        {t.statusPage.columns.quarantined}
                      </dt>
                      <dd
                        className={`mt-0.5 font-mono font-semibold tabular-nums ${
                          run.rows_quarantined > 0 ? "text-amber-300" : "text-slate-300"
                        }`}
                      >
                        {formatNumber(run.rows_quarantined, locale, 0)}
                      </dd>
                    </div>
                    <div>
                      <dt className="text-[10px] text-slate-400">
                        {t.statusPage.columns.duration}
                      </dt>
                      <dd className="mt-0.5 font-mono font-semibold text-slate-300 tabular-nums">
                        {duration}
                      </dd>
                    </div>
                  </dl>

                  <div className="mt-2.5 flex items-center justify-between gap-2 border-t border-slate-800/60 pt-2 text-[11px] text-slate-400">
                    <span className="truncate font-mono">{run.watermark_value ?? "—"}</span>
                    <span className="shrink-0 font-mono text-slate-300">
                      {formatRelativeAge(
                        run.finished_at ?? run.started_at,
                        locale,
                        referenceNow,
                      )}
                    </span>
                  </div>
                </article>
              );
            })}
          </div>
        </>
      )}
    </section>
  );
}
