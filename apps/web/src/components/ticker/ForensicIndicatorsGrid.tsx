"use client";

import { Building2, FileSpreadsheet, Scale, ShieldAlert } from "lucide-react";

import type { QuarterlyFinancialItem, TickerLatestMetrics } from "@/lib/api/types";
import { formatNumber } from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";
import {
  classifyAccrualsRatio,
  classifyAltmanZ,
  classifyBeneishM,
  computeAccrualsRatio,
} from "@/lib/ticker/forensic";

interface ForensicIndicatorsGridProps {
  latest: TickerLatestMetrics | null;
  latestQuarter: QuarterlyFinancialItem | null;
  isBankingSector: boolean;
}

function zoneBadgeClass(tone: "good" | "warn" | "bad" | "info" | "muted"): string {
  switch (tone) {
    case "good":
      return "border-emerald-500/35 bg-emerald-500/12 text-emerald-300";
    case "warn":
      return "border-amber-500/35 bg-amber-500/12 text-amber-300";
    case "bad":
      return "border-rose-500/40 bg-rose-500/15 text-rose-300";
    case "info":
      return "border-sky-500/35 bg-sky-500/12 text-sky-300";
    default:
      return "border-slate-700 bg-slate-800/70 text-slate-400";
  }
}

function clampPct(value: number): number {
  return Math.max(4, Math.min(96, value));
}

export function ForensicIndicatorsGrid({
  latest,
  latestQuarter,
  isBankingSector,
}: ForensicIndicatorsGridProps) {
  const { locale, t } = useLocale();

  const altmanZ = latest?.altman_z_score ?? null;
  const altmanZone = classifyAltmanZ(altmanZ, isBankingSector);
  const altmanTone =
    altmanZone === "safe"
      ? "good"
      : altmanZone === "bank_adjusted"
        ? "info"
        : altmanZone === "grey"
          ? "warn"
          : altmanZone === "distress"
            ? "bad"
            : "muted";
  const altmanMarkerPct = altmanZ !== null ? clampPct((altmanZ / 6) * 100) : null;

  const beneishM = latest?.beneish_m_score ?? null;
  const beneishZone = classifyBeneishM(beneishM);
  const beneishTone =
    beneishZone === "clean"
      ? "good"
      : beneishZone === "elevated"
        ? "bad"
        : "muted";
  // Map Beneish M from [-4.0, 0.0] across 0..100% with cutoff at -1.78 (~55.5%)
  const beneishMarkerPct =
    beneishM !== null ? clampPct(((beneishM + 4.0) / 4.0) * 100) : null;

  const accruals = computeAccrualsRatio(latestQuarter);
  const accrualsZone = classifyAccrualsRatio(accruals);
  const accrualsTone =
    accrualsZone === "cash_backed"
      ? "good"
      : accrualsZone === "neutral"
        ? "warn"
        : accrualsZone === "high_accruals"
          ? "bad"
          : "muted";
  // Map Accruals from [-0.20, +0.25] across 0..100%
  const accrualsMarkerPct =
    accruals !== null ? clampPct(((accruals + 0.2) / 0.45) * 100) : null;

  return (
    <section aria-label={t.tickerPage.forensic.sectionTitle} className="space-y-4">
      <div className="flex items-center justify-between gap-2">
        <h2 className="text-base font-bold text-white">
          {t.tickerPage.forensic.sectionTitle}
        </h2>
        {isBankingSector && (
          <span className="inline-flex items-center gap-1.5 rounded-full border border-sky-500/35 bg-sky-500/10 px-2.5 py-0.5 text-xs font-semibold text-sky-300">
            <Building2 className="h-3.5 w-3.5" aria-hidden="true" />
            <span>{t.tickerPage.bankingAdjustedBadge}</span>
          </span>
        )}
      </div>

      <div className="grid gap-4 md:grid-cols-3">
        {/* Altman Z-Score Card */}
        <article
          data-testid="forensic-altman-card"
          className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5"
        >
          <div className="flex items-start justify-between gap-2">
            <div className="flex items-center gap-2">
              <span className="flex h-8 w-8 items-center justify-center rounded-lg bg-emerald-500/12 text-emerald-400">
                <Scale className="h-4 w-4" aria-hidden="true" />
              </span>
              <h3 className="text-sm font-bold text-white">
                {t.tickerPage.forensic.altmanTitle}
              </h3>
            </div>
            <span
              className={`rounded-full border px-2 py-0.5 text-[11px] font-semibold whitespace-nowrap ${zoneBadgeClass(altmanTone)}`}
            >
              {t.tickerPage.forensic.altmanZones[altmanZone]}
            </span>
          </div>

          <p className="mt-4 font-mono text-3xl font-extrabold text-white tabular-nums">
            {formatNumber(altmanZ, locale, 2)}
          </p>

          <div className="mt-3">
            <div className="relative h-2 overflow-hidden rounded-full bg-slate-800">
              <div className="absolute inset-y-0 left-0 w-[30%] bg-rose-500/70" />
              <div className="absolute inset-y-0 left-[30%] w-[20%] bg-amber-400/70" />
              <div className="absolute inset-y-0 left-[50%] right-0 bg-emerald-500/70" />
              {altmanMarkerPct !== null && (
                <div
                  style={{ left: `${altmanMarkerPct}%` }}
                  className="absolute top-1/2 h-3.5 w-1.5 -translate-x-1/2 -translate-y-1/2 rounded-full bg-white shadow"
                />
              )}
            </div>
            <div className="mt-1 flex justify-between font-mono text-[10px] text-slate-500">
              <span>0.0</span>
              <span>1.81</span>
              <span>2.99</span>
              <span>6.0+</span>
            </div>
          </div>

          <p className="mt-3 text-xs leading-relaxed text-slate-400">
            {isBankingSector
              ? t.tickerPage.forensic.altmanBankNote
              : t.tickerPage.forensic.altmanCorpNote}
          </p>
          <p className="mt-2 font-mono text-[10px] text-slate-500">
            {t.tickerPage.forensic.altmanFormula}
          </p>
        </article>

        {/* Beneish M-Score Card */}
        <article
          data-testid="forensic-beneish-card"
          className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5"
        >
          <div className="flex items-start justify-between gap-2">
            <div className="flex items-center gap-2">
              <span className="flex h-8 w-8 items-center justify-center rounded-lg bg-sky-500/12 text-sky-400">
                <ShieldAlert className="h-4 w-4" aria-hidden="true" />
              </span>
              <h3 className="text-sm font-bold text-white">
                {t.tickerPage.forensic.beneishTitle}
              </h3>
            </div>
            <span
              className={`rounded-full border px-2 py-0.5 text-[11px] font-semibold whitespace-nowrap ${zoneBadgeClass(beneishTone)}`}
            >
              {t.tickerPage.forensic.beneishZones[beneishZone]}
            </span>
          </div>

          <p className="mt-4 font-mono text-3xl font-extrabold text-white tabular-nums">
            {formatNumber(beneishM, locale, 2)}
          </p>

          <div className="mt-3">
            <div className="relative h-2 overflow-hidden rounded-full bg-slate-800">
              <div className="absolute inset-y-0 left-0 w-[55.5%] bg-emerald-500/70" />
              <div className="absolute inset-y-0 left-[55.5%] right-0 bg-rose-500/75" />
              {beneishMarkerPct !== null && (
                <div
                  style={{ left: `${beneishMarkerPct}%` }}
                  className="absolute top-1/2 h-3.5 w-1.5 -translate-x-1/2 -translate-y-1/2 rounded-full bg-white shadow"
                />
              )}
            </div>
            <div className="mt-1 flex justify-between font-mono text-[10px] text-slate-500">
              <span>-4.0</span>
              <span>-1.78</span>
              <span>0.0+</span>
            </div>
          </div>

          <p className="mt-3 text-xs leading-relaxed text-slate-400">
            {t.tickerPage.forensic.beneishNote}
          </p>
          <p className="mt-2 font-mono text-[10px] text-slate-500">
            {t.tickerPage.forensic.beneishFormula}
          </p>
        </article>

        {/* Cash-Flow Accruals Quality Card */}
        <article
          data-testid="forensic-accruals-card"
          className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5"
        >
          <div className="flex items-start justify-between gap-2">
            <div className="flex items-center gap-2">
              <span className="flex h-8 w-8 items-center justify-center rounded-lg bg-amber-500/12 text-amber-400">
                <FileSpreadsheet className="h-4 w-4" aria-hidden="true" />
              </span>
              <h3 className="text-sm font-bold text-white">
                {t.tickerPage.forensic.accrualsTitle}
              </h3>
            </div>
            <span
              className={`rounded-full border px-2 py-0.5 text-[11px] font-semibold whitespace-nowrap ${zoneBadgeClass(accrualsTone)}`}
            >
              {t.tickerPage.forensic.accrualsZones[accrualsZone]}
            </span>
          </div>

          <p className="mt-4 font-mono text-3xl font-extrabold text-white tabular-nums">
            {formatNumber(accruals, locale, 3)}
          </p>

          <div className="mt-3">
            <div className="relative h-2 overflow-hidden rounded-full bg-slate-800">
              <div className="absolute inset-y-0 left-0 w-[44%] bg-emerald-500/70" />
              <div className="absolute inset-y-0 left-[44%] w-[18%] bg-amber-400/70" />
              <div className="absolute inset-y-0 left-[62%] right-0 bg-rose-500/75" />
              {accrualsMarkerPct !== null && (
                <div
                  style={{ left: `${accrualsMarkerPct}%` }}
                  className="absolute top-1/2 h-3.5 w-1.5 -translate-x-1/2 -translate-y-1/2 rounded-full bg-white shadow"
                />
              )}
            </div>
            <div className="mt-1 flex justify-between font-mono text-[10px] text-slate-500">
              <span>-0.20</span>
              <span>0.00</span>
              <span>+0.08</span>
              <span>+0.25</span>
            </div>
          </div>

          <p className="mt-3 text-xs leading-relaxed text-slate-400">
            {t.tickerPage.forensic.accrualsNote}
          </p>
          <p className="mt-2 font-mono text-[10px] text-slate-500">
            {t.tickerPage.forensic.accrualsFormula}
          </p>
        </article>
      </div>
    </section>
  );
}
