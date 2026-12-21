"use client";

import { useEffect, useMemo, useRef, useState } from "react";
import {
  CandlestickSeries,
  ColorType,
  createChart,
  HistogramSeries,
  type Time,
} from "lightweight-charts";
import { LineChart } from "lucide-react";

import type { OhlcvPoint } from "@/lib/api/types";
import { formatDate, formatIdr, formatPercent } from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";
import { filterOhlcvByRange, type ChartTimeframe } from "@/lib/ticker/forensic";

const TIMEFRAMES: readonly ChartTimeframe[] = ["1M", "3M", "6M", "1Y"];

function formatCompactVolume(vol: number): string {
  if (vol >= 1e9) return `${(vol / 1e9).toFixed(2)}B`;
  if (vol >= 1e6) return `${(vol / 1e6).toFixed(1)}M`;
  if (vol >= 1e3) return `${(vol / 1e3).toFixed(0)}K`;
  return String(vol);
}

export function LightweightPriceChart({
  ticker,
  series,
}: {
  ticker: string;
  series: OhlcvPoint[];
}) {
  const { locale, t } = useLocale();
  const [timeframe, setTimeframe] = useState<ChartTimeframe>("6M");
  const [hovered, setHovered] = useState<OhlcvPoint | null>(null);
  const containerRef = useRef<HTMLDivElement | null>(null);

  const visibleSeries = useMemo(
    () => filterOhlcvByRange(series, timeframe),
    [series, timeframe],
  );

  const pointByDate = useMemo(() => {
    const map = new Map<string, OhlcvPoint>();
    for (const pt of visibleSeries) {
      map.set(pt.trade_date, pt);
    }
    return map;
  }, [visibleSeries]);

  useEffect(() => {
    const container = containerRef.current;
    if (!container || visibleSeries.length === 0) return;

    const chart = createChart(container, {
      width: container.clientWidth,
      height: 360,
      layout: {
        background: { type: ColorType.Solid, color: "#09101e" },
        textColor: "#94a3b8",
        attributionLogo: true,
      },
      grid: {
        vertLines: { color: "rgba(148, 163, 184, 0.08)" },
        horzLines: { color: "rgba(148, 163, 184, 0.08)" },
      },
      crosshair: {
        vertLine: { color: "rgba(56, 189, 248, 0.45)", labelBackgroundColor: "#0f172a" },
        horzLine: { color: "rgba(56, 189, 248, 0.45)", labelBackgroundColor: "#0f172a" },
      },
      rightPriceScale: {
        borderColor: "rgba(148, 163, 184, 0.16)",
      },
      timeScale: {
        borderColor: "rgba(148, 163, 184, 0.16)",
        timeVisible: false,
      },
    });

    const candleSeries = chart.addSeries(CandlestickSeries, {
      upColor: "#10b981",
      downColor: "#f43f5e",
      borderVisible: false,
      wickUpColor: "#34d399",
      wickDownColor: "#fb7185",
    });

    candleSeries.priceScale().applyOptions({
      scaleMargins: { top: 0.08, bottom: 0.25 },
    });

    const volumeSeries = chart.addSeries(HistogramSeries, {
      priceFormat: { type: "volume" },
      priceScaleId: "",
    });

    volumeSeries.priceScale().applyOptions({
      scaleMargins: { top: 0.78, bottom: 0 },
    });

    candleSeries.setData(
      visibleSeries.map((pt) => ({
        time: pt.trade_date as Time,
        open: pt.open,
        high: pt.high,
        low: pt.low,
        close: pt.close,
      })),
    );

    volumeSeries.setData(
      visibleSeries.map((pt) => ({
        time: pt.trade_date as Time,
        value: pt.volume,
        color:
          pt.close >= pt.open
            ? "rgba(16, 185, 129, 0.35)"
            : "rgba(244, 63, 94, 0.35)",
      })),
    );

    chart.timeScale().fitContent();

    chart.subscribeCrosshairMove((param) => {
      if (!param.time) {
        setHovered(null);
        return;
      }
      const key = typeof param.time === "string" ? param.time : null;
      if (key) {
        setHovered(pointByDate.get(key) ?? null);
      }
    });

    const resizeObserver = new ResizeObserver((entries) => {
      const entry = entries[0];
      if (!entry) return;
      const nextWidth = Math.floor(entry.contentRect.width);
      if (nextWidth > 0) {
        chart.applyOptions({ width: nextWidth });
      }
    });
    resizeObserver.observe(container);

    return () => {
      resizeObserver.disconnect();
      chart.remove();
    };
  }, [visibleSeries, pointByDate]);

  const activePoint = hovered ?? visibleSeries[visibleSeries.length - 1] ?? null;
  const change = activePoint?.daily_change_pct ?? null;

  return (
    <section
      data-testid="lightweight-price-chart"
      className="rounded-2xl border border-slate-800 bg-[#0c1424] p-5 sm:p-6"
    >
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div className="flex items-start gap-2.5">
          <span className="flex h-9 w-9 shrink-0 items-center justify-center rounded-xl border border-emerald-500/30 bg-emerald-500/12 text-emerald-400">
            <LineChart className="h-5 w-5" aria-hidden="true" />
          </span>
          <div>
            <h2 className="text-base font-bold text-white">
              {t.tickerPage.chart.title} — <span className="font-mono">{ticker}.JK</span>
            </h2>
            <p className="mt-0.5 text-xs text-slate-400">{t.tickerPage.chart.subtitle}</p>
          </div>
        </div>

        <div className="inline-flex rounded-xl border border-slate-800 bg-slate-950/80 p-1 text-xs">
          {TIMEFRAMES.map((tf) => {
            const active = timeframe === tf;
            return (
              <button
                key={tf}
                type="button"
                onClick={() => {
                  setHovered(null);
                  setTimeframe(tf);
                }}
                aria-pressed={active}
                data-testid={`chart-range-${tf}`}
                className={`cursor-pointer rounded-lg px-2.5 py-1 font-mono font-semibold transition-colors ${
                  active
                    ? "bg-emerald-500 text-slate-950"
                    : "text-slate-300 hover:text-white"
                }`}
              >
                {tf}
              </button>
            );
          })}
        </div>
      </div>

      {/* Live Crosshair OHLCV Readout */}
      {activePoint && (
        <div className="mt-4 flex flex-wrap items-center gap-x-4 gap-y-1.5 rounded-xl border border-slate-800/80 bg-slate-950/70 px-3.5 py-2 font-mono text-xs tabular-nums">
          <span className="text-slate-400">{formatDate(activePoint.trade_date, locale)}</span>
          <span className="text-slate-300">
            <strong className="text-slate-500">{t.tickerPage.chart.open}</strong>{" "}
            {formatIdr(activePoint.open, locale)}
          </span>
          <span className="text-slate-300">
            <strong className="text-slate-500">{t.tickerPage.chart.high}</strong>{" "}
            {formatIdr(activePoint.high, locale)}
          </span>
          <span className="text-slate-300">
            <strong className="text-slate-500">{t.tickerPage.chart.low}</strong>{" "}
            {formatIdr(activePoint.low, locale)}
          </span>
          <span className="font-semibold text-white">
            <strong className="text-slate-500">{t.tickerPage.chart.close}</strong>{" "}
            {formatIdr(activePoint.close, locale)}
          </span>
          <span
            className={
              (change ?? 0) > 0
                ? "font-semibold text-emerald-400"
                : (change ?? 0) < 0
                  ? "font-semibold text-rose-400"
                  : "text-slate-400"
            }
          >
            {formatPercent(change, locale, { signed: true })}
          </span>
          <span className="text-slate-400">
            <strong className="text-slate-500">{t.tickerPage.chart.volume}</strong>{" "}
            {formatCompactVolume(activePoint.volume)}
          </span>
        </div>
      )}

      {visibleSeries.length === 0 ? (
        <div className="mt-4 flex h-[320px] items-center justify-center rounded-xl border border-dashed border-slate-800 bg-slate-950/50 px-4 text-sm text-slate-400">
          {t.tickerPage.chart.noData}
        </div>
      ) : (
        <div
          ref={containerRef}
          className="mt-3 w-full overflow-hidden rounded-xl border border-slate-800/80"
        />
      )}
    </section>
  );
}
