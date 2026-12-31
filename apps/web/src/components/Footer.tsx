"use client";

import Link from "next/link";
import { ExternalLink, Mail, MapPin, ShieldCheck, TrendingUp } from "lucide-react";

import { getPublicConfig } from "@/lib/config";
import { useLocale } from "@/lib/i18n/LocaleProvider";

export function Footer() {
  const { t } = useLocale();
  const config = getPublicConfig();

  return (
    <footer className="mt-auto border-t border-slate-800/80 bg-[#050911]">
      <div className="mx-auto max-w-7xl px-4 py-10 sm:px-6 lg:px-8">
        <div className="grid gap-8 md:grid-cols-12">
          <div className="md:col-span-5">
            <div className="flex items-center gap-2.5">
              <span className="flex h-8 w-8 items-center justify-center rounded-lg border border-emerald-400/30 bg-emerald-500/10 text-emerald-400">
                <TrendingUp className="h-4 w-4" aria-hidden="true" />
              </span>
              <div>
                <p className="text-sm font-bold text-white">{t.brand.name}</p>
                <p className="text-xs text-slate-400">{t.brand.attribution}</p>
              </div>
            </div>
            <p className="mt-3 max-w-xl text-sm leading-relaxed text-slate-400">
              {t.footer.description}
            </p>
            <div className="mt-4 inline-flex items-center gap-2 rounded-full border border-emerald-500/20 bg-emerald-500/5 px-3 py-1 text-xs font-medium text-emerald-300">
              <ShieldCheck className="h-3.5 w-3.5" aria-hidden="true" />
              <span>{t.footer.builtWith}</span>
            </div>
          </div>

          <div className="md:col-span-2">
            <h2 className="text-xs font-semibold tracking-wider text-slate-300 uppercase">
              {t.footer.navigationTitle}
            </h2>
            <ul className="mt-3 space-y-2 text-sm text-slate-400">
              <li>
                <Link href="/" className="transition-colors hover:text-emerald-300">
                  {t.nav.screener}
                </Link>
              </li>
              <li>
                <Link href="/watchlist" className="transition-colors hover:text-emerald-300">
                  {t.nav.watchlist}
                </Link>
              </li>
              <li>
                <Link href="/pricing" className="transition-colors hover:text-emerald-300">
                  {t.footer.pricingLink}
                </Link>
              </li>
              <li>
                <Link href="/status" className="transition-colors hover:text-emerald-300">
                  {t.nav.status}
                </Link>
              </li>
            </ul>
          </div>

          <div className="md:col-span-2">
            <h2 className="text-xs font-semibold tracking-wider text-slate-300 uppercase">
              {t.footer.legalTitle}
            </h2>
            <ul className="mt-3 space-y-2 text-sm text-slate-400">
              <li>
                <Link href="/terms" className="transition-colors hover:text-emerald-300">
                  {t.footer.termsLink}
                </Link>
              </li>
              <li>
                <Link href="/refund-policy" className="transition-colors hover:text-emerald-300">
                  {t.footer.refundLink}
                </Link>
              </li>
              <li>
                <Link href="/privacy" className="transition-colors hover:text-emerald-300">
                  {t.footer.privacyLink}
                </Link>
              </li>
            </ul>
          </div>

          <div className="md:col-span-3">
            <h2 className="text-xs font-semibold tracking-wider text-slate-300 uppercase">
              {t.footer.resourcesTitle}
            </h2>
            <ul className="mt-3 space-y-2 text-sm text-slate-400">
              <li>
                <a
                  href={`mailto:${config.businessEmail}`}
                  className="inline-flex items-center gap-1.5 break-all transition-colors hover:text-sky-300"
                >
                  <Mail className="h-3.5 w-3.5 shrink-0 text-sky-400" aria-hidden="true" />
                  <span>{config.businessEmail}</span>
                </a>
              </li>
              <li className="flex items-center gap-1.5 text-xs text-slate-400">
                <MapPin className="h-3.5 w-3.5 shrink-0 text-emerald-400" aria-hidden="true" />
                <span>{config.businessLocation}</span>
              </li>
              <li className="text-xs text-slate-500">{t.footer.supportHours}</li>
              <li>
                <a
                  href={config.telegramBotUrl}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="inline-flex items-center gap-1 transition-colors hover:text-sky-300"
                >
                  <span>{t.nav.telegramBot}</span>
                  <ExternalLink className="h-3 w-3" aria-hidden="true" />
                </a>
              </li>
              <li>
                <a
                  href={config.githubRepoUrl}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="inline-flex items-center gap-1 transition-colors hover:text-white"
                >
                  <span>{t.nav.github}</span>
                  <ExternalLink className="h-3 w-3" aria-hidden="true" />
                </a>
              </li>
              <li>
                <a
                  href={`${config.apiBaseUrl}/docs`}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="inline-flex items-center gap-1 transition-colors hover:text-white"
                >
                  <span>{t.footer.apiDocs}</span>
                  <ExternalLink className="h-3 w-3" aria-hidden="true" />
                </a>
              </li>
            </ul>
          </div>
        </div>

        <div className="mt-8 border-t border-slate-800/80 pt-6">
          <p className="text-xs leading-relaxed text-slate-500">{t.footer.disclaimer}</p>
          <p className="mt-3 text-xs font-medium text-slate-400">{t.footer.copyright}</p>
        </div>
      </div>
    </footer>
  );
}
