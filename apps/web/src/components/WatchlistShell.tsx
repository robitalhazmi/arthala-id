"use client";

import { Calendar, CheckCircle2, Send, Sparkles } from "lucide-react";

import { getPublicConfig } from "@/lib/config";
import { useLocale } from "@/lib/i18n/LocaleProvider";

export function WatchlistShell() {
  const { t } = useLocale();
  const config = getPublicConfig();

  return (
    <section className="mx-auto max-w-7xl px-4 py-10 sm:px-6 lg:px-8">
      <p className="text-xs font-semibold tracking-wider text-emerald-400 uppercase">
        {t.watchlistPage.eyebrow}
      </p>
      <h1 className="mt-2 text-3xl font-extrabold tracking-tight text-white">
        {t.watchlistPage.title}
      </h1>
      <p className="mt-2 max-w-2xl text-sm leading-relaxed text-slate-400">
        {t.watchlistPage.subtitle}
      </p>

      <div className="mt-8 grid gap-6 md:grid-cols-2">
        <article className="rounded-2xl border border-slate-800 bg-[#0c1424] p-6">
          <h2 className="text-lg font-bold text-white">{t.watchlistPage.freeTierTitle}</h2>
          <p className="mt-1 font-mono text-xl font-bold text-slate-200 tabular-nums">
            {t.watchlistPage.freeTierPrice}
          </p>
          <ul className="mt-5 space-y-2.5 text-sm text-slate-300">
            {t.watchlistPage.freeTierFeatures.map((feature) => (
              <li key={feature} className="flex items-start gap-2.5">
                <CheckCircle2
                  className="mt-0.5 h-4 w-4 shrink-0 text-slate-400"
                  aria-hidden="true"
                />
                <span>{feature}</span>
              </li>
            ))}
          </ul>
          <a
            href={config.telegramBotUrl}
            target="_blank"
            rel="noopener noreferrer"
            className="mt-6 inline-flex w-full items-center justify-center gap-2 rounded-xl border border-slate-700 bg-slate-900 px-4 py-2.5 text-sm font-semibold text-white transition-colors hover:border-sky-500/40 hover:text-sky-300"
          >
            <Send className="h-4 w-4" aria-hidden="true" />
            <span>{t.watchlistPage.connectTelegramCta}</span>
          </a>
        </article>

        <article className="rounded-2xl border border-emerald-500/40 bg-gradient-to-b from-emerald-950/30 to-[#0c1424] p-6 shadow-lg">
          <div className="flex items-center justify-between gap-2">
            <h2 className="text-lg font-bold text-white">{t.watchlistPage.proTierTitle}</h2>
            <span className="inline-flex items-center gap-1 rounded-full bg-emerald-500/15 px-2.5 py-1 text-xs font-semibold text-emerald-300">
              <Sparkles className="h-3.5 w-3.5" aria-hidden="true" />
              <span>{t.watchlistPage.proTierBadge}</span>
            </span>
          </div>
          <p className="mt-1 font-mono text-xl font-bold text-emerald-300 tabular-nums">
            {t.watchlistPage.proTierPrice}
          </p>
          <ul className="mt-5 space-y-2.5 text-sm text-slate-200">
            {t.watchlistPage.proTierFeatures.map((feature) => (
              <li key={feature} className="flex items-start gap-2.5">
                <CheckCircle2
                  className="mt-0.5 h-4 w-4 shrink-0 text-emerald-400"
                  aria-hidden="true"
                />
                <span>{feature}</span>
              </li>
            ))}
          </ul>
          {config.mayarProUrl ? (
            <a
              href={config.mayarProUrl}
              target="_blank"
              rel="noopener noreferrer"
              className="mt-6 inline-flex w-full items-center justify-center gap-2 rounded-xl bg-emerald-500 px-4 py-2.5 text-sm font-semibold text-slate-950 transition-colors hover:bg-emerald-400"
            >
              <span>{t.watchlistPage.upgradeProCta}</span>
            </a>
          ) : (
            <div className="mt-6 inline-flex w-full items-center justify-center rounded-xl border border-emerald-500/30 bg-emerald-500/10 px-4 py-2.5 text-sm font-semibold text-emerald-200">
              {t.watchlistPage.upgradeProPending}
            </div>
          )}
        </article>
      </div>

      <div className="mt-8 rounded-2xl border border-dashed border-slate-700 bg-[#0c1424]/70 p-6">
        <div className="flex items-center gap-2.5 text-white">
          <Calendar className="h-5 w-5 text-emerald-400" aria-hidden="true" />
          <h2 className="text-base font-bold">{t.watchlistPage.calendarPreviewTitle}</h2>
        </div>
        <p className="mt-2 text-sm text-slate-400">{t.watchlistPage.calendarPreviewDesc}</p>
      </div>
    </section>
  );
}
