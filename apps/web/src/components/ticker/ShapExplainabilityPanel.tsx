"use client";

import { useState } from "react";
import { ArrowDownRight, ArrowUpRight, BrainCircuit, Sparkles } from "lucide-react";

import { RiskTierBadge } from "@/components/screener/RiskTierBadge";
import {
  arthalaApi,
  type PredictDistressResponse,
  type RiskTier,
  type ShapDriverExplanation,
} from "@/lib/api";
import { formatPercent } from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";

interface ShapExplainabilityPanelProps {
  ticker: string;
  distressProb: number | null;
  riskTier: RiskTier | null;
  modelVersion: string | null;
  shapEn: ShapDriverExplanation[];
  shapId: ShapDriverExplanation[];
}

export function ShapExplainabilityPanel({
  ticker,
  distressProb,
  riskTier,
  modelVersion,
  shapEn,
  shapId,
}: ShapExplainabilityPanelProps) {
  const { locale, t } = useLocale();
  const [liveResult, setLiveResult] = useState<PredictDistressResponse | null>(null);
  const [running, setRunning] = useState(false);
  const [liveError, setLiveError] = useState<string | null>(null);

  const activeProb = liveResult ? liveResult.distress_prob : distressProb;
  const activeTier = liveResult ? liveResult.risk_tier : riskTier;
  const activeVersion = liveResult ? liveResult.model_version : modelVersion;
  const activeDrivers =
    locale === "id"
      ? liveResult
        ? liveResult.shap_top3_id
        : shapId
      : liveResult
        ? liveResult.shap_top3_en
        : shapEn;

  const probPct = activeProb !== null ? Math.max(0, Math.min(100, activeProb * 100)) : null;
  const maxAbsShap = Math.max(
    0.05,
    ...activeDrivers.map((d) => Math.abs(d.shap_value)),
  );

  async function handleRunLiveInference() {
    setRunning(true);
    setLiveError(null);
    try {
      const res = await arthalaApi.predictDistress({ ticker, top_k: 3 });
      setLiveResult(res);
    } catch {
      setLiveError(t.tickerPage.shap.liveInferenceUnavailable);
    } finally {
      setRunning(false);
    }
  }

  return (
    <aside
      data-testid="shap-explainability-panel"
      className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5 sm:p-6"
    >
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div className="flex items-start gap-2.5">
          <span className="flex h-9 w-9 shrink-0 items-center justify-center rounded-xl border border-sky-500/30 bg-sky-500/12 text-sky-400">
            <BrainCircuit className="h-5 w-5" aria-hidden="true" />
          </span>
          <div>
            <h2 className="text-base font-bold text-white">{t.tickerPage.shap.title}</h2>
            <p className="mt-0.5 text-xs text-slate-400">{t.tickerPage.shap.subtitle}</p>
          </div>
        </div>
        <RiskTierBadge tier={activeTier} />
      </div>

      {/* Distress Probability Meter */}
      <div className="mt-5 rounded-xl border border-slate-800/90 bg-slate-950/70 p-4">
        <div className="flex items-baseline justify-between gap-2">
          <span className="text-xs font-semibold text-slate-400">
            {t.tickerPage.shap.probabilityLabel}
          </span>
          <span
            data-testid="shap-distress-prob"
            className={`font-mono text-2xl font-extrabold tabular-nums ${
              activeTier === "HIGH_RISK"
                ? "text-rose-400"
                : activeTier === "WATCH"
                  ? "text-amber-300"
                  : "text-emerald-300"
            }`}
          >
            {probPct !== null ? formatPercent(probPct, locale, { decimals: 1 }) : "—"}
          </span>
        </div>

        <div className="mt-2.5 h-2.5 overflow-hidden rounded-full bg-slate-800">
          <div
            style={{ width: `${probPct ?? 0}%` }}
            className={`h-full rounded-full transition-all duration-300 ${
              activeTier === "HIGH_RISK"
                ? "bg-gradient-to-r from-amber-500 to-rose-500"
                : activeTier === "WATCH"
                  ? "bg-gradient-to-r from-emerald-500 to-amber-400"
                  : "bg-emerald-500"
            }`}
          />
        </div>

        <div className="mt-3 flex flex-wrap items-center justify-between gap-2 text-[11px] text-slate-400">
          <span className="font-mono">
            {t.tickerPage.shap.modelLabel}:{" "}
            <strong className="text-slate-200">{activeVersion ?? "—"}</strong>
          </span>
          <button
            type="button"
            disabled={running}
            onClick={() => void handleRunLiveInference()}
            className="inline-flex cursor-pointer items-center gap-1.5 rounded-lg border border-sky-500/35 bg-sky-500/12 px-2.5 py-1 text-[11px] font-semibold text-sky-300 transition-colors hover:bg-sky-500/20 disabled:cursor-not-allowed disabled:opacity-60"
          >
            <Sparkles className="h-3 w-3" aria-hidden="true" />
            <span>
              {running
                ? t.tickerPage.shap.runningInference
                : t.tickerPage.shap.runLiveInference}
            </span>
          </button>
        </div>

        {liveResult && (
          <p className="mt-2 font-mono text-[11px] text-emerald-300">
            {t.tickerPage.shap.liveInferenceMeta
              .replace("{ms}", liveResult.inference_ms.toFixed(1))
              .replace("{source}", liveResult.model_source)}
          </p>
        )}
        {liveError && <p className="mt-2 text-[11px] text-amber-300">{liveError}</p>}
      </div>

      {/* Top-3 Bilingual SHAP Drivers */}
      <div className="mt-5">
        <h3 className="text-xs font-semibold tracking-wider text-slate-400 uppercase">
          {t.tickerPage.shap.topDriversTitle}
        </h3>

        {activeDrivers.length === 0 ? (
          <p className="mt-3 text-xs text-slate-400">{t.tickerPage.shap.empty}</p>
        ) : (
          <ol className="mt-3 space-y-3" data-testid="shap-drivers-list">
            {activeDrivers.slice(0, 3).map((driver, idx) => {
              const increases = driver.direction === "increases_risk";
              const barWidthPct = Math.max(
                10,
                Math.min(100, (Math.abs(driver.shap_value) / maxAbsShap) * 100),
              );
              const signedShap = `${driver.shap_value >= 0 ? "+" : ""}${driver.shap_value.toFixed(2)}`;

              return (
                <li
                  key={`${driver.feature}-${idx}`}
                  className="rounded-xl border border-slate-800/90 bg-slate-950/60 p-3.5"
                >
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex items-center gap-2">
                      <span className="inline-flex h-5 w-5 items-center justify-center rounded-md bg-slate-800 font-mono text-[11px] font-bold text-slate-300">
                        {idx + 1}
                      </span>
                      <span className="text-xs font-bold text-white">{driver.label}</span>
                      <span className="rounded bg-slate-800/90 px-1.5 py-0.5 font-mono text-[11px] text-slate-300">
                        {driver.formatted_value}
                      </span>
                    </div>
                    <span
                      className={`inline-flex items-center gap-1 font-mono text-xs font-bold tabular-nums ${
                        increases ? "text-rose-400" : "text-emerald-400"
                      }`}
                    >
                      {increases ? (
                        <ArrowUpRight className="h-3.5 w-3.5" aria-hidden="true" />
                      ) : (
                        <ArrowDownRight className="h-3.5 w-3.5" aria-hidden="true" />
                      )}
                      <span>{signedShap}</span>
                    </span>
                  </div>

                  <div className="mt-2 h-1.5 overflow-hidden rounded-full bg-slate-800">
                    <div
                      style={{ width: `${barWidthPct}%` }}
                      className={`h-full rounded-full ${
                        increases ? "bg-rose-500" : "bg-emerald-500"
                      }`}
                    />
                  </div>

                  <p className="mt-2 text-xs leading-relaxed text-slate-300">
                    {driver.reason}
                  </p>

                  <div className="mt-2 flex items-center justify-between text-[10px] font-semibold uppercase">
                    <span className={increases ? "text-rose-300/90" : "text-emerald-300/90"}>
                      {increases
                        ? t.tickerPage.shap.increasesRisk
                        : t.tickerPage.shap.reducesRisk}
                    </span>
                    <span className="text-slate-500">
                      {t.tickerPage.shap.impact[driver.impact_magnitude]}
                    </span>
                  </div>
                </li>
              );
            })}
          </ol>
        )}
      </div>
    </aside>
  );
}
