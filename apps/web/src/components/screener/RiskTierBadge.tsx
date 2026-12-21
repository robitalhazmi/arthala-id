"use client";

import type { RiskTier } from "@/lib/api/types";
import { useLocale } from "@/lib/i18n/LocaleProvider";

const TIER_STYLES: Record<RiskTier, { badge: string; dot: string }> = {
  SAFE: {
    badge: "border-emerald-500/35 bg-emerald-500/12 text-emerald-300",
    dot: "bg-emerald-400",
  },
  WATCH: {
    badge: "border-amber-500/35 bg-amber-500/12 text-amber-300",
    dot: "bg-amber-400",
  },
  HIGH_RISK: {
    badge: "border-rose-500/40 bg-rose-500/15 text-rose-300",
    dot: "bg-rose-400",
  },
};

export function RiskTierBadge({ tier }: { tier: RiskTier | null }) {
  const { t } = useLocale();

  if (!tier) {
    return (
      <span className="inline-flex items-center rounded-full border border-slate-700 bg-slate-800/70 px-2.5 py-0.5 text-xs font-medium text-slate-400">
        —
      </span>
    );
  }

  const style = TIER_STYLES[tier];
  return (
    <span
      className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-semibold whitespace-nowrap ${style.badge}`}
    >
      <span className={`h-1.5 w-1.5 rounded-full ${style.dot}`} aria-hidden="true" />
      <span>{t.common.riskTiers[tier]}</span>
    </span>
  );
}
