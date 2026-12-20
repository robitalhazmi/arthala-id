"use client";

import { useEffect, useState } from "react";
import { Activity, CheckCircle2, Database, RefreshCw, ShieldAlert } from "lucide-react";

import { arthalaApi, type SystemStatusResponse } from "@/lib/api";
import { formatDate } from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";

export function StatusShell() {
  const { locale, t } = useLocale();
  const [data, setData] = useState<SystemStatusResponse | null>(null);
  const [state, setState] = useState<"loading" | "ready" | "offline">("loading");
  const [refreshTick, setRefreshTick] = useState(0);

  useEffect(() => {
    const controller = new AbortController();
    let active = true;

    arthalaApi
      .getSystemStatus({ signal: controller.signal })
      .then((res) => {
        if (!active) return;
        setData(res);
        setState("ready");
      })
      .catch(() => {
        if (!active) return;
        setData(null);
        setState("offline");
      });

    return () => {
      active = false;
      controller.abort();
    };
  }, [refreshTick]);

  const healthy = state === "ready" && data?.overall_status === "healthy";

  return (
    <section className="mx-auto max-w-7xl px-4 py-10 sm:px-6 lg:px-8">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div>
          <p className="text-xs font-semibold tracking-wider text-sky-400 uppercase">
            {t.statusPage.eyebrow}
          </p>
          <h1 className="mt-2 text-3xl font-extrabold tracking-tight text-white">
            {t.statusPage.title}
          </h1>
          <p className="mt-2 max-w-2xl text-sm leading-relaxed text-slate-400">
            {t.statusPage.subtitle}
          </p>
        </div>

        <button
          type="button"
          onClick={() => {
            setState("loading");
            setRefreshTick((n) => n + 1);
          }}
          className="inline-flex cursor-pointer items-center gap-2 rounded-xl border border-slate-700 bg-slate-900 px-3.5 py-2 text-xs font-semibold text-slate-200 transition-colors hover:border-sky-500/40 hover:text-sky-300"
        >
          <RefreshCw
            className={`h-3.5 w-3.5 ${state === "loading" ? "animate-spin" : ""}`}
            aria-hidden="true"
          />
          <span>{t.common.retry}</span>
        </button>
      </div>

      <div
        className={`mt-6 flex flex-wrap items-center justify-between gap-3 rounded-2xl border p-5 ${
          healthy
            ? "border-emerald-500/35 bg-emerald-500/10 text-emerald-200"
            : "border-amber-500/35 bg-amber-500/10 text-amber-200"
        }`}
      >
        <div className="flex items-center gap-2.5 text-sm font-bold">
          {healthy ? (
            <CheckCircle2 className="h-5 w-5 text-emerald-400" aria-hidden="true" />
          ) : (
            <ShieldAlert className="h-5 w-5 text-amber-400" aria-hidden="true" />
          )}
          <span>
            {state === "loading"
              ? t.common.loading
              : healthy
                ? t.statusPage.overallHealthy
                : t.statusPage.overallDegraded}
          </span>
        </div>
        {data?.checked_at_utc && (
          <span className="font-mono text-xs opacity-80">
            {t.statusPage.checkedAt}: {formatDate(data.checked_at_utc, locale)}
          </span>
        )}
      </div>

      <dl className="mt-6 grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <div className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5">
          <dt className="flex items-center gap-2 text-xs font-medium text-slate-400">
            <Database className="h-3.5 w-3.5 text-emerald-400" aria-hidden="true" />
            <span>{t.statusPage.databaseLabel}</span>
          </dt>
          <dd className="mt-2 font-mono text-lg font-bold text-white">
            {data
              ? data.database_ok
                ? t.statusPage.databaseOk
                : t.statusPage.databaseDown
              : "—"}
          </dd>
        </div>

        <div className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5">
          <dt className="text-xs font-medium text-slate-400">{t.common.tickersTracked}</dt>
          <dd className="mt-2 font-mono text-lg font-bold text-white tabular-nums">
            {data ? data.tickers_tracked : "—"}
          </dd>
        </div>

        <div className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5">
          <dt className="text-xs font-medium text-slate-400">{t.common.quarantineRows}</dt>
          <dd className="mt-2 font-mono text-lg font-bold text-white tabular-nums">
            {data ? data.total_rows_quarantined_recent : "—"}
          </dd>
        </div>

        <div className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5">
          <dt className="flex items-center gap-2 text-xs font-medium text-slate-400">
            <Activity className="h-3.5 w-3.5 text-sky-400" aria-hidden="true" />
            <span>{t.common.modelVersion}</span>
          </dt>
          <dd className="mt-2 truncate font-mono text-sm font-bold text-emerald-300">
            {data ? data.active_model_version : "—"}
          </dd>
        </div>
      </dl>

      <div className="mt-8 rounded-2xl border border-slate-800 bg-[#0c1424] p-6">
        <h2 className="text-base font-bold text-white">{t.statusPage.pipelinesTitle}</h2>
        {data && data.pipelines.length > 0 ? (
          <div className="mt-4 overflow-x-auto">
            <table className="w-full text-left text-sm">
              <thead>
                <tr className="border-b border-slate-800 text-xs text-slate-400 uppercase">
                  <th className="py-2.5 pr-4">{t.statusPage.columns.pipeline}</th>
                  <th className="py-2.5 pr-4">{t.statusPage.columns.status}</th>
                  <th className="py-2.5 pr-4">{t.statusPage.columns.processed}</th>
                  <th className="py-2.5 pr-4">{t.statusPage.columns.quarantined}</th>
                  <th className="py-2.5">{t.statusPage.columns.watermark}</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70 font-mono text-xs">
                {data.pipelines.map((run) => (
                  <tr key={run.run_id}>
                    <td className="py-3 pr-4 font-semibold text-white">{run.pipeline_name}</td>
                    <td className="py-3 pr-4 text-emerald-300">{run.status}</td>
                    <td className="py-3 pr-4 text-slate-200 tabular-nums">{run.rows_processed}</td>
                    <td className="py-3 pr-4 text-slate-200 tabular-nums">
                      {run.rows_quarantined}
                    </td>
                    <td className="py-3 text-slate-400">{run.watermark_value ?? "—"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <p className="mt-3 text-sm text-slate-400">{t.statusPage.pipelinesEmpty}</p>
        )}
      </div>
    </section>
  );
}
