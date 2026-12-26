"use client";

import { useEffect, useState, type FormEvent } from "react";
import Link from "next/link";
import { useRouter } from "next/navigation";
import {
  Activity,
  ArrowRight,
  BrainCircuit,
  Database,
  Radio,
  RefreshCw,
  Search,
  Sparkles,
} from "lucide-react";

import { StockScreener } from "@/components/screener/StockScreener";
import { arthalaApi, type SystemStatusResponse } from "@/lib/api";
import { getPublicConfig } from "@/lib/config";
import { normalizeTicker } from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";

const FEATURED_TICKERS = ["BBCA", "BBRI", "BMRI", "ASII", "TLKM", "UNTR"] as const;

export function HomeWorkspace() {
  const router = useRouter();
  const { t } = useLocale();
  const config = getPublicConfig();

  const [tickerInput, setTickerInput] = useState("");
  const [statusData, setStatusData] = useState<SystemStatusResponse | null>(null);
  const [probeState, setProbeState] = useState<"loading" | "online" | "offline">("loading");
  const [probeTick, setProbeTick] = useState(0);

  useEffect(() => {
    const controller = new AbortController();
    let active = true;

    async function probeApi() {
      setProbeState("loading");
      try {
        const res = await arthalaApi.getSystemStatus({ signal: controller.signal });
        if (!active) return;
        setStatusData(res);
        setProbeState("online");
      } catch {
        if (!active || controller.signal.aborted) return;
        setStatusData(null);
        setProbeState("offline");
      }
    }

    void probeApi();

    return () => {
      active = false;
      controller.abort();
    };
  }, [probeTick]);

  function handleQuickJump(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const cleaned = normalizeTicker(tickerInput);
    if (!cleaned) return;
    router.push(`/ticker/${cleaned}`);
  }

  return (
    <div className="arthala-grid-bg">
      <section className="mx-auto max-w-7xl px-4 pt-12 pb-10 sm:px-6 lg:px-8 lg:pt-16">
        <div className="grid items-start gap-8 lg:grid-cols-12">
          <div className="lg:col-span-7">
            <div className="inline-flex items-center gap-2 rounded-full border border-emerald-500/30 bg-emerald-500/10 px-3.5 py-1 text-xs font-semibold text-emerald-300">
              <Sparkles className="h-3.5 w-3.5" aria-hidden="true" />
              <span>{t.home.eyebrow}</span>
            </div>

            <h1 className="mt-5 text-3xl font-extrabold tracking-tight text-white sm:text-5xl sm:leading-[1.1]">
              {t.home.headline}
            </h1>

            <p className="mt-4 max-w-2xl text-base leading-relaxed text-slate-300 sm:text-lg">
              {t.home.subheadline}
            </p>

            <form onSubmit={handleQuickJump} className="mt-7 max-w-xl">
              <label htmlFor="quick-jump-ticker" className="sr-only">
                {t.home.quickJumpLabel}
              </label>
              <div className="flex flex-col gap-2.5 sm:flex-row">
                <div className="relative flex-1">
                  <Search
                    className="pointer-events-none absolute top-1/2 left-3.5 h-4 w-4 -translate-y-1/2 text-slate-400"
                    aria-hidden="true"
                  />
                  <input
                    id="quick-jump-ticker"
                    type="text"
                    value={tickerInput}
                    onChange={(e) => setTickerInput(e.target.value)}
                    placeholder={t.home.quickJumpPlaceholder}
                    className="h-11 w-full rounded-xl border border-slate-700/90 bg-slate-900/90 pr-4 pl-10 text-sm text-white placeholder-slate-400 focus:border-emerald-400 focus:ring-2 focus:ring-emerald-500/25 focus:outline-none"
                  />
                </div>
                <button
                  type="submit"
                  className="inline-flex h-11 cursor-pointer items-center justify-center gap-2 rounded-xl bg-emerald-500 px-5 text-sm font-semibold text-slate-950 shadow-sm transition-colors hover:bg-emerald-400"
                >
                  <span>{t.home.quickJumpSubmit}</span>
                  <ArrowRight className="h-4 w-4" aria-hidden="true" />
                </button>
              </div>
            </form>

            <div className="mt-5 flex flex-wrap items-center gap-2">
              <span className="text-xs font-medium text-slate-400">
                {t.home.featuredTickersLabel}:
              </span>
              {FEATURED_TICKERS.map((symbol) => (
                <Link
                  key={symbol}
                  href={`/ticker/${symbol}`}
                  className="rounded-lg border border-slate-700/80 bg-slate-900/80 px-2.5 py-1 font-mono text-xs font-semibold text-slate-200 transition-colors hover:border-emerald-500/50 hover:text-emerald-300"
                >
                  {symbol}
                </Link>
              ))}
            </div>

            <div className="mt-7 flex flex-wrap gap-3">
              <Link
                href="/watchlist"
                className="inline-flex items-center gap-2 rounded-xl border border-slate-700 bg-slate-900/90 px-4 py-2.5 text-sm font-semibold text-slate-100 transition-colors hover:border-slate-500 hover:bg-slate-800"
              >
                <span>{t.home.ctaWatchlist}</span>
                <ArrowRight className="h-4 w-4 text-emerald-400" aria-hidden="true" />
              </Link>
              <Link
                href="/status"
                className="inline-flex items-center gap-2 rounded-xl border border-slate-800 bg-slate-950/70 px-4 py-2.5 text-sm font-semibold text-slate-300 transition-colors hover:border-sky-500/40 hover:text-sky-300"
              >
                <Activity className="h-4 w-4 text-sky-400" aria-hidden="true" />
                <span>{t.home.ctaStatus}</span>
              </Link>
            </div>
          </div>

          <aside className="rounded-2xl border border-slate-800 bg-[#0c1424]/95 p-6 shadow-xl lg:col-span-5">
            <div className="flex items-start justify-between gap-3">
              <div>
                <h2 className="text-sm font-bold text-white">{t.home.telemetryTitle}</h2>
                <p className="mt-1 text-xs text-slate-400">{t.home.telemetrySubtitle}</p>
              </div>
              <span
                className={`inline-flex shrink-0 items-center gap-1.5 rounded-full px-2.5 py-1 text-xs font-semibold ${
                  probeState === "online"
                    ? "border border-emerald-500/30 bg-emerald-500/10 text-emerald-300"
                    : probeState === "loading"
                      ? "border border-sky-500/30 bg-sky-500/10 text-sky-300"
                      : "border border-amber-500/30 bg-amber-500/10 text-amber-300"
                }`}
              >
                <span
                  className={`h-2 w-2 rounded-full ${
                    probeState === "online"
                      ? "bg-emerald-400"
                      : probeState === "loading"
                        ? "animate-pulse bg-sky-400"
                        : "bg-amber-400"
                  }`}
                />
                <span>
                  {probeState === "online"
                    ? t.common.live
                    : probeState === "loading"
                      ? t.common.loading
                      : t.common.offline}
                </span>
              </span>
            </div>

            <dl className="mt-5 grid grid-cols-2 gap-3 text-sm">
              <div className="rounded-xl border border-slate-800/90 bg-slate-950/60 p-3.5">
                <dt className="text-xs text-slate-400">{t.common.tickersTracked}</dt>
                <dd className="mt-1 font-mono text-lg font-bold text-white tabular-nums">
                  {statusData ? statusData.tickers_tracked : "—"}
                </dd>
              </div>
              <div className="rounded-xl border border-slate-800/90 bg-slate-950/60 p-3.5">
                <dt className="text-xs text-slate-400">{t.common.quarantineRows}</dt>
                <dd className="mt-1 font-mono text-lg font-bold text-white tabular-nums">
                  {statusData ? statusData.total_rows_quarantined_recent : "—"}
                </dd>
              </div>
              <div className="rounded-xl border border-slate-800/90 bg-slate-950/60 p-3.5">
                <dt className="text-xs text-slate-400">{t.common.modelVersion}</dt>
                <dd
                  className={`mt-1 truncate font-mono text-xs font-semibold ${
                    statusData ? "text-emerald-300" : "text-slate-400"
                  }`}
                >
                  {statusData ? statusData.active_model_version : "—"}
                </dd>
              </div>
              <div className="rounded-xl border border-slate-800/90 bg-slate-950/60 p-3.5">
                <dt className="text-xs text-slate-400">{t.common.driftStatus}</dt>
                <dd className="mt-1 text-xs font-semibold">
                  {statusData ? (
                    <span
                      className={
                        statusData.drift_detected ? "text-rose-400" : "text-emerald-300"
                      }
                    >
                      {statusData.drift_detected
                        ? t.common.driftDetected
                        : t.common.driftClean}
                    </span>
                  ) : (
                    <span className="text-slate-400">—</span>
                  )}
                </dd>
              </div>
            </dl>

            <div className="mt-4 flex items-center justify-between gap-2 rounded-xl border border-slate-800/80 bg-slate-950/80 px-3.5 py-2.5 text-xs">
              <span className="shrink-0 text-slate-400">{t.common.apiEndpoint}</span>
              <div className="flex min-w-0 items-center gap-2">
                <code className="truncate font-mono text-sky-300">{config.apiBaseUrl}</code>
                {probeState === "offline" && (
                  <button
                    type="button"
                    onClick={() => setProbeTick((n) => n + 1)}
                    className="inline-flex shrink-0 cursor-pointer items-center gap-1 rounded-md border border-amber-400/40 bg-amber-500/15 px-2 py-0.5 text-[11px] font-semibold text-amber-200 transition-colors hover:bg-amber-500/25"
                  >
                    <RefreshCw className="h-3 w-3" aria-hidden="true" />
                    <span>{t.common.retry}</span>
                  </button>
                )}
              </div>
            </div>
          </aside>
        </div>
      </section>

      <StockScreener />

      <section className="mx-auto max-w-7xl px-4 pb-16 sm:px-6 lg:px-8">
        <h2 className="text-xs font-semibold tracking-wider text-slate-400 uppercase">
          {t.home.pillarsTitle}
        </h2>
        <div className="mt-4 grid gap-5 md:grid-cols-3">
          <article className="rounded-2xl border border-slate-800 bg-[#0c1424] p-6">
            <span className="inline-flex h-10 w-10 items-center justify-center rounded-xl border border-emerald-500/25 bg-emerald-500/10 text-emerald-400">
              <Database className="h-5 w-5" aria-hidden="true" />
            </span>
            <h3 className="mt-4 text-base font-bold text-white">
              {t.home.pillars.lakehouse.title}
            </h3>
            <p className="mt-2 text-sm leading-relaxed text-slate-400">
              {t.home.pillars.lakehouse.description}
            </p>
          </article>

          <article className="rounded-2xl border border-slate-800 bg-[#0c1424] p-6">
            <span className="inline-flex h-10 w-10 items-center justify-center rounded-xl border border-sky-500/25 bg-sky-500/10 text-sky-400">
              <BrainCircuit className="h-5 w-5" aria-hidden="true" />
            </span>
            <h3 className="mt-4 text-base font-bold text-white">
              {t.home.pillars.mlops.title}
            </h3>
            <p className="mt-2 text-sm leading-relaxed text-slate-400">
              {t.home.pillars.mlops.description}
            </p>
          </article>

          <article className="rounded-2xl border border-slate-800 bg-[#0c1424] p-6">
            <span className="inline-flex h-10 w-10 items-center justify-center rounded-xl border border-amber-500/25 bg-amber-500/10 text-amber-400">
              <Radio className="h-5 w-5" aria-hidden="true" />
            </span>
            <h3 className="mt-4 text-base font-bold text-white">
              {t.home.pillars.streaming.title}
            </h3>
            <p className="mt-2 text-sm leading-relaxed text-slate-400">
              {t.home.pillars.streaming.description}
            </p>
          </article>
        </div>
      </section>
    </div>
  );
}
