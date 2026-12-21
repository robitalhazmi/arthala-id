import type { Locale } from "@/lib/i18n";

const INTL_LOCALE: Record<Locale, string> = {
  en: "en-US",
  id: "id-ID",
};

/** Normalize an IDX ticker symbol by uppercasing, trimming, and removing any `.JK` suffix. */
export function normalizeTicker(raw: string): string {
  const cleaned = raw.trim().toUpperCase();
  if (cleaned.endsWith(".JK")) {
    return cleaned.slice(0, -3);
  }
  return cleaned.replace(/[^A-Z0-9]/g, "").slice(0, 10);
}

/** Format an IDR amount with thousand separators (e.g., `Rp10,250` in EN or `Rp10.250` in ID). */
export function formatIdr(value: number | null | undefined, locale: Locale): string {
  if (value === null || value === undefined || !Number.isFinite(value)) {
    return "—";
  }
  const formatted = new Intl.NumberFormat(INTL_LOCALE[locale], {
    maximumFractionDigits: 0,
  }).format(Math.round(value));
  return `Rp${formatted}`;
}

/** Format large IDR numbers (market cap, revenue) into compact Trillion / Billion notation. */
export function formatIdrCompact(
  value: number | null | undefined,
  locale: Locale,
): string {
  if (value === null || value === undefined || !Number.isFinite(value)) {
    return "—";
  }
  const abs = Math.abs(value);
  const sign = value < 0 ? "-" : "";
  const fmt = (n: number) =>
    new Intl.NumberFormat(INTL_LOCALE[locale], {
      minimumFractionDigits: 1,
      maximumFractionDigits: 2,
    }).format(n);

  if (abs >= 1e12) {
    return `${sign}Rp${fmt(abs / 1e12)}T`;
  }
  if (abs >= 1e9) {
    const suffix = locale === "id" ? "M" : "B";
    return `${sign}Rp${fmt(abs / 1e9)}${suffix}`;
  }
  if (abs >= 1e6) {
    const suffix = locale === "id" ? "Jt" : "M";
    return `${sign}Rp${fmt(abs / 1e6)}${suffix}`;
  }
  return formatIdr(value, locale);
}

export function formatPercent(
  value: number | null | undefined,
  locale: Locale,
  options?: { signed?: boolean; decimals?: number },
): string {
  if (value === null || value === undefined || !Number.isFinite(value)) {
    return "—";
  }
  const decimals = options?.decimals ?? 2;
  const formatted = new Intl.NumberFormat(INTL_LOCALE[locale], {
    minimumFractionDigits: decimals,
    maximumFractionDigits: decimals,
  }).format(Math.abs(value));

  if (options?.signed) {
    const prefix = value > 0 ? "+" : value < 0 ? "-" : "";
    return `${prefix}${formatted}%`;
  }
  const prefix = value < 0 ? "-" : "";
  return `${prefix}${formatted}%`;
}

export function formatMultiple(
  value: number | null | undefined,
  locale: Locale,
): string {
  if (value === null || value === undefined || !Number.isFinite(value)) {
    return "—";
  }
  const formatted = new Intl.NumberFormat(INTL_LOCALE[locale], {
    minimumFractionDigits: 2,
    maximumFractionDigits: 2,
  }).format(value);
  return `${formatted}x`;
}

export function formatNumber(
  value: number | null | undefined,
  locale: Locale,
  decimals = 2,
): string {
  if (value === null || value === undefined || !Number.isFinite(value)) {
    return "—";
  }
  return new Intl.NumberFormat(INTL_LOCALE[locale], {
    minimumFractionDigits: decimals,
    maximumFractionDigits: decimals,
  }).format(value);
}

export function formatDate(
  isoDate: string | null | undefined,
  locale: Locale,
): string {
  if (!isoDate) {
    return "—";
  }
  const parsed = new Date(isoDate);
  if (Number.isNaN(parsed.getTime())) {
    return isoDate;
  }
  return new Intl.DateTimeFormat(INTL_LOCALE[locale], {
    year: "numeric",
    month: "short",
    day: "2-digit",
  }).format(parsed);
}

export function formatDateTime(
  isoTimestamp: string | null | undefined,
  locale: Locale,
): string {
  if (!isoTimestamp) {
    return "—";
  }
  const parsed = new Date(isoTimestamp);
  if (Number.isNaN(parsed.getTime())) {
    return isoTimestamp;
  }
  const formatted = new Intl.DateTimeFormat(INTL_LOCALE[locale], {
    year: "numeric",
    month: "short",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
    timeZone: "UTC",
  }).format(parsed);
  return `${formatted} UTC`;
}
