"use client";

import type { DividendSafetyTier } from "@/lib/api/types";
import { useLocale } from "@/lib/i18n/LocaleProvider";

const SAFETY_STYLES: Record<DividendSafetyTier, { badge: string; dot: string }> = {
  SAFE: {
    badge: "border-emerald-500/35 bg-emerald-500/12 text-emerald-300",
    dot: "bg-emerald-400",
  },
  WATCH: {
    badge: "border-amber-500/35 bg-amber-500/12 text-amber-300",
    dot: "bg-amber-400",
  },
  AT_RISK: {
    badge: "border-rose-500/40 bg-rose-500/15 text-rose-300",
    dot: "bg-rose-400",
  },
};

interface DividendSafetyBadgeProps {
  tier: DividendSafetyTier | null;
  cutProb?: number | null;
  compact?: boolean;
}

export function DividendSafetyBadge({
  tier,
  cutProb = null,
  compact = false,
}: DividendSafetyBadgeProps) {
  const { t } = useLocale();

  if (!tier) {
    return (
      <span
        data-testid="dividend-safety-badge-pending"
        className="inline-flex items-center rounded-full border border-slate-700 bg-slate-800/70 px-2 py-0.5 text-[11px] font-medium text-slate-400 whitespace-nowrap"
      >
        {t.common.dividendSafety.pending}
      </span>
    );
  }

  const style = SAFETY_STYLES[tier];
  const pctLabel =
    cutProb !== null && Number.isFinite(cutProb)
      ? `${Math.round(Math.min(Math.max(cutProb, 0), 1) * 100)}%`
      : null;

  return (
    <div
      data-testid={`dividend-safety-badge-${tier.toLowerCase()}`}
      className="inline-flex flex-col items-end gap-0.5"
    >
      <span
        className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-[11px] font-semibold whitespace-nowrap ${style.badge}`}
      >
        <span className={`h-1.5 w-1.5 rounded-full ${style.dot}`} aria-hidden="true" />
        <span>{t.common.dividendSafety[tier]}</span>
      </span>
      {!compact && pctLabel !== null && (
        <span className="font-mono text-[10px] text-slate-400 tabular-nums whitespace-nowrap">
          {t.common.dividendSafety.cutProb.replace("{pct}", pctLabel)}
        </span>
      )}
    </div>
  );
}
