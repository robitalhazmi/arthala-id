"use client";

import Link from "next/link";
import { ArrowLeft, Mail, MapPin, Scale, Send, ShieldCheck } from "lucide-react";

import { getPublicConfig } from "@/lib/config";
import { useLocale } from "@/lib/i18n/LocaleProvider";

export type LegalDocKind = "terms" | "refund" | "privacy";

interface LegalDocumentViewProps {
  kind: LegalDocKind;
}

export function LegalDocumentView({ kind }: LegalDocumentViewProps) {
  const { t } = useLocale();
  const config = getPublicConfig();
  const shared = t.legalPages;
  const doc = shared[kind];

  const tabs: { kind: LegalDocKind; href: string; label: string }[] = [
    { kind: "terms", href: "/terms", label: t.footer.termsLink },
    { kind: "refund", href: "/refund-policy", label: t.footer.refundLink },
    { kind: "privacy", href: "/privacy", label: t.footer.privacyLink },
  ];

  return (
    <div className="mx-auto max-w-4xl space-y-8 px-4 py-10 sm:px-6 lg:px-8">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <Link
          href="/pricing"
          className="inline-flex items-center gap-1.5 text-xs font-semibold text-emerald-300 hover:text-emerald-200"
        >
          <ArrowLeft className="h-3.5 w-3.5" aria-hidden="true" />
          <span>{shared.backToPricing}</span>
        </Link>

        <nav aria-label="Legal documents" className="flex flex-wrap gap-1.5">
          {tabs.map((tab) => {
            const active = tab.kind === kind;
            return (
              <Link
                key={tab.href}
                href={tab.href}
                className={`rounded-lg px-3 py-1.5 text-xs font-semibold transition ${
                  active
                    ? "border border-emerald-500/40 bg-emerald-500/15 text-emerald-300"
                    : "border border-slate-800 bg-slate-900/70 text-slate-300 hover:border-slate-700 hover:text-white"
                }`}
              >
                {tab.label}
              </Link>
            );
          })}
        </nav>
      </div>

      <article
        data-testid={`legal-doc-${kind}`}
        className="rounded-3xl border border-slate-800 bg-[#0c1424] p-6 sm:p-10"
      >
        <div className="flex items-center gap-2 text-xs font-semibold tracking-[0.14em] text-emerald-400 uppercase">
          {kind === "privacy" ? (
            <ShieldCheck className="h-4 w-4" aria-hidden="true" />
          ) : (
            <Scale className="h-4 w-4" aria-hidden="true" />
          )}
          <span>{doc.eyebrow}</span>
        </div>

        <h1 className="mt-2 text-2xl font-extrabold tracking-tight text-white sm:text-3xl">
          {doc.title}
        </h1>
        <p className="mt-1.5 text-xs text-slate-400">{shared.lastUpdated}</p>
        <p className="mt-4 text-sm leading-relaxed text-slate-300">{doc.intro}</p>

        <div className="mt-8 space-y-6 border-t border-slate-800/90 pt-7">
          {doc.sections.map((section) => (
            <section key={section.heading}>
              <h2 className="text-base font-bold text-white">{section.heading}</h2>
              <p className="mt-2 text-sm leading-relaxed text-slate-300">{section.body}</p>
            </section>
          ))}
        </div>

        {/* Business Contact & Legal Notice */}
        <div className="mt-10 rounded-2xl border border-slate-800 bg-slate-950/70 p-5">
          <h2 className="text-sm font-bold text-white">{shared.contactTitle}</h2>
          <p className="mt-1.5 text-xs leading-relaxed text-slate-400">{shared.contactBody}</p>
          <div className="mt-4 flex flex-wrap gap-4 text-xs">
            <a
              href={`mailto:${config.businessEmail}`}
              className="inline-flex items-center gap-1.5 font-semibold text-sky-300 hover:text-sky-200"
            >
              <Mail className="h-3.5 w-3.5" aria-hidden="true" />
              <span>{config.businessEmail}</span>
            </a>
            <a
              href={config.telegramBotUrl}
              target="_blank"
              rel="noopener noreferrer"
              className="inline-flex items-center gap-1.5 font-semibold text-sky-300 hover:text-sky-200"
            >
              <Send className="h-3.5 w-3.5" aria-hidden="true" />
              <span>@{config.telegramBotUsername}</span>
            </a>
            <span className="inline-flex items-center gap-1.5 text-slate-300">
              <MapPin className="h-3.5 w-3.5 text-emerald-400" aria-hidden="true" />
              <span>{config.businessLocation}</span>
            </span>
          </div>
          <p className="mt-4 border-t border-slate-800/80 pt-3 text-[11px] text-slate-400">
            {shared.legalNoticePrefix} {config.businessLocation}.
          </p>
        </div>
      </article>
    </div>
  );
}
