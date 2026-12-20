"use client";

import Link from "next/link";
import { ArrowLeft, BarChart3, BrainCircuit, LineChart } from "lucide-react";

import { normalizeTicker } from "@/lib/format";
import { useLocale } from "@/lib/i18n/LocaleProvider";

export function TickerShell({ symbol }: { symbol: string }) {
  const { t } = useLocale();
  const normalized = normalizeTicker(symbol) || "BBCA";

  return (
    <section className="mx-auto max-w-7xl px-4 py-10 sm:px-6 lg:px-8">
      <Link
        href="/"
        className="inline-flex items-center gap-1.5 text-xs font-semibold text-slate-400 transition-colors hover:text-emerald-300"
      >
        <ArrowLeft className="h-3.5 w-3.5" aria-hidden="true" />
        <span>{t.tickerPage.backToScreener}</span>
      </Link>

      <div className="mt-4 flex flex-wrap items-center justify-between gap-4">
        <div>
          <p className="text-xs font-semibold tracking-wider text-emerald-400 uppercase">
            {t.tickerPage.eyebrow}
          </p>
          <h1 className="mt-1 font-mono text-3xl font-extrabold text-white sm:text-4xl">
            {normalized}.JK
          </h1>
          <p className="mt-2 max-w-2xl text-sm text-slate-400">{t.tickerPage.subtitle}</p>
        </div>
        <span className="rounded-full border border-emerald-500/30 bg-emerald-500/10 px-3 py-1 text-xs font-semibold text-emerald-300">
          {t.common.comingSoon}
        </span>
      </div>

      <div className="mt-8 grid gap-5 lg:grid-cols-3">
        <article className="rounded-2xl border border-slate-800 bg-[#0c1424] p-6 lg:col-span-2">
          <span className="inline-flex h-9 w-9 items-center justify-center rounded-lg bg-emerald-500/10 text-emerald-400">
            <LineChart className="h-5 w-5" aria-hidden="true" />
          </span>
          <h2 className="mt-4 text-base font-bold text-white">
            {t.tickerPage.chartCardTitle}
          </h2>
          <p className="mt-2 text-sm text-slate-400">
            {t.tickerPage.chartCardDesc.replace("{symbol}", normalized)}
          </p>
        </article>

        <article className="rounded-2xl border border-slate-800 bg-[#0c1424] p-6">
          <span className="inline-flex h-9 w-9 items-center justify-center rounded-lg bg-sky-500/10 text-sky-400">
            <BrainCircuit className="h-5 w-5" aria-hidden="true" />
          </span>
          <h2 className="mt-4 text-base font-bold text-white">
            {t.tickerPage.shapCardTitle}
          </h2>
          <p className="mt-2 text-sm text-slate-400">{t.tickerPage.shapCardDesc}</p>
        </article>

        <article className="rounded-2xl border border-slate-800 bg-[#0c1424] p-6 lg:col-span-3">
          <span className="inline-flex h-9 w-9 items-center justify-center rounded-lg bg-amber-500/10 text-amber-400">
            <BarChart3 className="h-5 w-5" aria-hidden="true" />
          </span>
          <h2 className="mt-4 text-base font-bold text-white">
            {t.tickerPage.fundamentalsCardTitle}
          </h2>
          <p className="mt-2 text-sm text-slate-400">{t.tickerPage.fundamentalsCardDesc}</p>
        </article>
      </div>
    </section>
  );
}
