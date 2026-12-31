"use client";

import Link from "next/link";
import { ArrowRight, CheckCircle2, QrCode, Sparkles } from "lucide-react";

import { useLocale } from "@/lib/i18n/LocaleProvider";

export function ProUpgradeCard() {
  const { t } = useLocale();
  const pricingHref = "/pricing#order";

  return (
    <section
      data-testid="pro-upgrade-section"
      className="grid gap-5 md:grid-cols-2"
    >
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

        <p className="mt-4 flex items-start gap-1.5 text-xs text-slate-400">
          <QrCode className="mt-0.5 h-3.5 w-3.5 shrink-0 text-emerald-400" aria-hidden="true" />
          <span>{t.watchlistPage.qrisNote}</span>
        </p>

        <div className="mt-5 space-y-2.5">
          <Link
            href={pricingHref}
            data-testid="onsite-pro-checkout-link"
            className="inline-flex w-full items-center justify-center gap-2 rounded-xl bg-emerald-500 px-4 py-2.5 text-sm font-bold text-slate-950 transition-colors hover:bg-emerald-400"
          >
            <span>{t.watchlistPage.upgradeProCta}</span>
            <ArrowRight className="h-4 w-4" aria-hidden="true" />
          </Link>
          <p className="text-[11px] leading-relaxed text-slate-400">
            {t.watchlistPage.upgradeProPendingNote}{" "}
            <Link href="/terms" className="text-emerald-300 underline hover:text-emerald-200">
              {t.footer.termsLink}
            </Link>{" "}
            ·{" "}
            <Link
              href="/refund-policy"
              className="text-emerald-300 underline hover:text-emerald-200"
            >
              {t.footer.refundLink}
            </Link>
          </p>
        </div>
      </article>
    </section>
  );
}
