"use client";

import { useMemo, useState } from "react";
import { BarChart3 } from "lucide-react";

import type { QuarterlyFinancialItem } from "@/lib/api/types";
import { formatIdrCompact, formatNumber } from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";
import {
  formatQuarterLabel,
  sortFinancialsChronological,
} from "@/lib/ticker/forensic";

type FundamentalChartTab = "revenueProfit" | "cashFlow" | "eps";

const TABS: readonly FundamentalChartTab[] = ["revenueProfit", "cashFlow", "eps"];

export function QuarterlyFundamentalsPanel({
  financials,
}: {
  financials: QuarterlyFinancialItem[];
}) {
  const { locale, t } = useLocale();
  const [activeTab, setActiveTab] = useState<FundamentalChartTab>("revenueProfit");

  const ordered = useMemo(
    () => sortFinancialsChronological(financials).slice(-8),
    [financials],
  );

  const chartSeries = useMemo(() => {
    return ordered.map((row) => {
      const label = formatQuarterLabel(row);
      if (activeTab === "revenueProfit") {
        return {
          key: `${row.fiscal_year}-Q${row.fiscal_quarter}`,
          label,
          primary: row.revenue_idr ?? 0,
          secondary: row.net_income_idr ?? 0,
          single: false,
        };
      }
      if (activeTab === "cashFlow") {
        return {
          key: `${row.fiscal_year}-Q${row.fiscal_quarter}`,
          label,
          primary: row.operating_cf_idr ?? 0,
          secondary: row.net_income_idr ?? 0,
          single: false,
        };
      }
      return {
        key: `${row.fiscal_year}-Q${row.fiscal_quarter}`,
        label,
        primary: row.eps ?? 0,
        secondary: 0,
        single: true,
      };
    });
  }, [ordered, activeTab]);

  const { maxAbs, hasNegative } = useMemo(() => {
    const vals = chartSeries.flatMap((d) =>
      d.single ? [d.primary] : [d.primary, d.secondary],
    );
    const maxVal = Math.max(1, ...vals.map((v) => Math.abs(v)));
    return {
      maxAbs: maxVal,
      hasNegative: vals.some((v) => v < 0),
    };
  }, [chartSeries]);

  const primaryLegend =
    activeTab === "revenueProfit"
      ? t.tickerPage.fundamentals.legend.revenue
      : activeTab === "cashFlow"
        ? t.tickerPage.fundamentals.legend.operatingCf
        : t.tickerPage.fundamentals.legend.eps;

  const secondaryLegend =
    activeTab === "eps" ? null : t.tickerPage.fundamentals.legend.netIncome;

  const svgWidth = 640;
  const svgHeight = 220;
  const padTop = 18;
  const padBottom = 32;
  const plotHeight = svgHeight - padTop - padBottom;
  const baselineY = hasNegative ? padTop + plotHeight * 0.62 : padTop + plotHeight;
  const posScale = (baselineY - padTop) / maxAbs;
  const negScale = hasNegative ? (padTop + plotHeight - baselineY) / maxAbs : 0;

  function barRect(val: number): { y: number; height: number } {
    if (val >= 0) {
      const h = Math.max(2, val * posScale);
      return { y: baselineY - h, height: h };
    }
    const h = Math.max(2, Math.abs(val) * negScale);
    return { y: baselineY, height: h };
  }

  return (
    <section
      data-testid="quarterly-fundamentals-panel"
      className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5 sm:p-6"
    >
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div className="flex items-start gap-2.5">
          <span className="flex h-9 w-9 shrink-0 items-center justify-center rounded-xl border border-amber-500/30 bg-amber-500/12 text-amber-400">
            <BarChart3 className="h-5 w-5" aria-hidden="true" />
          </span>
          <div>
            <h2 className="text-base font-bold text-white">
              {t.tickerPage.fundamentals.title}
            </h2>
            <p className="mt-0.5 text-xs text-slate-400">
              {t.tickerPage.fundamentals.subtitle}
            </p>
          </div>
        </div>

        <div
          role="tablist"
          className="inline-flex flex-wrap rounded-xl border border-slate-800 bg-slate-950/80 p-1 text-xs"
        >
          {TABS.map((tab) => {
            const active = activeTab === tab;
            return (
              <button
                key={tab}
                type="button"
                role="tab"
                aria-selected={active}
                data-testid={`fundamentals-tab-${tab}`}
                onClick={() => setActiveTab(tab)}
                className={`cursor-pointer rounded-lg px-2.5 py-1.5 font-semibold transition-colors ${
                  active
                    ? "bg-emerald-500 text-slate-950"
                    : "text-slate-300 hover:text-white"
                }`}
              >
                {t.tickerPage.fundamentals.tabs[tab]}
              </button>
            );
          })}
        </div>
      </div>

      {ordered.length === 0 ? (
        <p className="mt-6 text-sm text-slate-400">{t.tickerPage.fundamentals.empty}</p>
      ) : (
        <>
          {/* Legend */}
          <div className="mt-4 flex flex-wrap items-center gap-4 text-xs text-slate-300">
            <span className="inline-flex items-center gap-1.5">
              <span className="h-2.5 w-2.5 rounded-sm bg-sky-400" />
              <span>{primaryLegend}</span>
            </span>
            {secondaryLegend && (
              <span className="inline-flex items-center gap-1.5">
                <span className="h-2.5 w-2.5 rounded-sm bg-emerald-400" />
                <span>{secondaryLegend}</span>
              </span>
            )}
          </div>

          {/* Responsive Grouped Bar Chart SVG */}
          <div className="mt-3 rounded-xl border border-slate-800/80 bg-slate-950/60 p-3">
            <svg
              viewBox={`0 0 ${svgWidth} ${svgHeight}`}
              className="h-52 w-full"
              role="img"
              aria-label={t.tickerPage.fundamentals.title}
            >
              {/* Subtle horizontal gridlines */}
              <line
                x1={12}
                y1={padTop}
                x2={svgWidth - 12}
                y2={padTop}
                stroke="rgba(148,163,184,0.12)"
                strokeDasharray="4 4"
              />
              <line
                x1={12}
                y1={baselineY}
                x2={svgWidth - 12}
                y2={baselineY}
                stroke="rgba(148,163,184,0.35)"
              />

              {chartSeries.map((pt, idx) => {
                const slotWidth = (svgWidth - 24) / Math.max(1, chartSeries.length);
                const centerX = 12 + slotWidth * idx + slotWidth / 2;
                const barWidth = pt.single
                  ? Math.min(28, slotWidth * 0.44)
                  : Math.min(20, slotWidth * 0.3);
                const pRect = barRect(pt.primary);
                const sRect = barRect(pt.secondary);

                return (
                  <g key={pt.key}>
                    {pt.single ? (
                      <rect
                        x={centerX - barWidth / 2}
                        y={pRect.y}
                        width={barWidth}
                        height={pRect.height}
                        rx={3}
                        fill={pt.primary < 0 ? "#fb7185" : "#38bdf8"}
                      >
                        <title>{`${pt.label}: ${formatNumber(pt.primary, locale, 1)}`}</title>
                      </rect>
                    ) : (
                      <>
                        <rect
                          x={centerX - barWidth - 2}
                          y={pRect.y}
                          width={barWidth}
                          height={pRect.height}
                          rx={3}
                          fill={pt.primary < 0 ? "#fb7185" : "#38bdf8"}
                        >
                          <title>{`${pt.label} ${primaryLegend}: ${formatIdrCompact(pt.primary, locale)}`}</title>
                        </rect>
                        <rect
                          x={centerX + 2}
                          y={sRect.y}
                          width={barWidth}
                          height={sRect.height}
                          rx={3}
                          fill={pt.secondary < 0 ? "#f43f5e" : "#10b981"}
                        >
                          <title>{`${pt.label} ${secondaryLegend ?? ""}: ${formatIdrCompact(pt.secondary, locale)}`}</title>
                        </rect>
                      </>
                    )}
                    <text
                      x={centerX}
                      y={svgHeight - 10}
                      textAnchor="middle"
                      fill="#94a3b8"
                      fontSize="11"
                      fontFamily="monospace"
                    >
                      {pt.label}
                    </text>
                  </g>
                );
              })}
            </svg>
          </div>

          {/* Quarterly Ledger Table */}
          <div className="mt-4 overflow-x-auto">
            <table className="w-full border-collapse text-left text-xs">
              <thead>
                <tr className="border-b border-slate-800 text-[11px] font-semibold tracking-wider text-slate-400 uppercase">
                  <th className="py-2 pr-3">{t.tickerPage.fundamentals.columns.period}</th>
                  <th className="px-3 py-2 text-right">
                    {t.tickerPage.fundamentals.columns.revenue}
                  </th>
                  <th className="px-3 py-2 text-right">
                    {t.tickerPage.fundamentals.columns.netIncome}
                  </th>
                  <th className="px-3 py-2 text-right">
                    {t.tickerPage.fundamentals.columns.operatingCf}
                  </th>
                  <th className="px-3 py-2 text-right">
                    {t.tickerPage.fundamentals.columns.equity}
                  </th>
                  <th className="py-2 pl-3 text-right">
                    {t.tickerPage.fundamentals.columns.eps}
                  </th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70 font-mono tabular-nums">
                {[...ordered].reverse().map((row) => (
                  <tr
                    key={`${row.fiscal_year}-Q${row.fiscal_quarter}`}
                    className="hover:bg-slate-900/60"
                  >
                    <td className="py-2.5 pr-3 font-semibold text-white whitespace-nowrap">
                      {formatQuarterLabel(row)}
                    </td>
                    <td className="px-3 py-2.5 text-right text-slate-200 whitespace-nowrap">
                      {formatIdrCompact(row.revenue_idr, locale)}
                    </td>
                    <td
                      className={`px-3 py-2.5 text-right whitespace-nowrap ${
                        (row.net_income_idr ?? 0) < 0 ? "text-rose-400" : "text-emerald-300"
                      }`}
                    >
                      {formatIdrCompact(row.net_income_idr, locale)}
                    </td>
                    <td
                      className={`px-3 py-2.5 text-right whitespace-nowrap ${
                        (row.operating_cf_idr ?? 0) < 0 ? "text-rose-400" : "text-sky-300"
                      }`}
                    >
                      {formatIdrCompact(row.operating_cf_idr, locale)}
                    </td>
                    <td className="px-3 py-2.5 text-right text-slate-300 whitespace-nowrap">
                      {formatIdrCompact(row.total_equity_idr, locale)}
                    </td>
                    <td
                      className={`py-2.5 pl-3 text-right whitespace-nowrap ${
                        (row.eps ?? 0) < 0 ? "text-rose-400" : "text-slate-200"
                      }`}
                    >
                      {formatNumber(row.eps, locale, 1)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </>
      )}
    </section>
  );
}
