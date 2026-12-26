import type {
  RiskTier,
  ScreenerQueryParams,
  ScreenerSortKey,
  SortDirection,
} from "@/lib/api/types";

export type ScreenerPresetId = "valueDividend" | "qualityBlueChip" | "forensicWatch";

export interface ScreenerFilterState {
  q: string;
  sector: string;
  riskTier: RiskTier | "";
  minPer: string;
  maxPer: string;
  minPbv: string;
  maxPbv: string;
  minRoe: string;
  maxDer: string;
  minDividendYield: string;
  onlyFca: boolean;
  sortBy: ScreenerSortKey;
  sortDir: SortDirection;
  page: number;
  pageSize: number;
}

export const DEFAULT_SCREENER_FILTERS: ScreenerFilterState = {
  q: "",
  sector: "",
  riskTier: "",
  minPer: "",
  maxPer: "",
  minPbv: "",
  maxPbv: "",
  minRoe: "",
  maxDer: "",
  minDividendYield: "",
  onlyFca: false,
  sortBy: "market_cap_idr",
  sortDir: "desc",
  page: 1,
  pageSize: 25,
};

export const SCREENER_PRESETS: Record<ScreenerPresetId, Partial<ScreenerFilterState>> = {
  valueDividend: {
    maxPer: "15",
    minRoe: "12",
    minDividendYield: "4",
    riskTier: "SAFE",
    sortBy: "dividend_yield_pct",
    sortDir: "desc",
  },
  qualityBlueChip: {
    minRoe: "15",
    maxDer: "6",
    riskTier: "SAFE",
    sortBy: "market_cap_idr",
    sortDir: "desc",
  },
  forensicWatch: {
    riskTier: "HIGH_RISK",
    sortBy: "distress_prob",
    sortDir: "desc",
  },
};

export function parseOptionalNumber(raw: string): number | undefined {
  const cleaned = raw.trim().replace(",", ".");
  if (!cleaned) return undefined;
  const parsed = Number(cleaned);
  return Number.isFinite(parsed) ? parsed : undefined;
}

export function applyScreenerPreset(
  presetId: ScreenerPresetId,
  pageSize = DEFAULT_SCREENER_FILTERS.pageSize,
): ScreenerFilterState {
  return {
    ...DEFAULT_SCREENER_FILTERS,
    ...SCREENER_PRESETS[presetId],
    page: 1,
    pageSize,
  };
}

export function toScreenerQueryParams(state: ScreenerFilterState): ScreenerQueryParams {
  const q = state.q.trim();
  return {
    q: q || undefined,
    sector: state.sector || undefined,
    risk_tier: state.riskTier || undefined,
    min_per: parseOptionalNumber(state.minPer),
    max_per: parseOptionalNumber(state.maxPer),
    min_pbv: parseOptionalNumber(state.minPbv),
    max_pbv: parseOptionalNumber(state.maxPbv),
    min_roe: parseOptionalNumber(state.minRoe),
    max_der: parseOptionalNumber(state.maxDer),
    min_dividend_yield: parseOptionalNumber(state.minDividendYield),
    only_fca: state.onlyFca ? true : undefined,
    sort_by: state.sortBy,
    sort_dir: state.sortDir,
    page: state.page,
    page_size: state.pageSize,
  };
}

export function countActiveFilters(state: ScreenerFilterState): number {
  let count = 0;
  if (state.q.trim()) count += 1;
  if (state.sector) count += 1;
  if (state.riskTier) count += 1;
  if (parseOptionalNumber(state.minPer) !== undefined) count += 1;
  if (parseOptionalNumber(state.maxPer) !== undefined) count += 1;
  if (parseOptionalNumber(state.minPbv) !== undefined) count += 1;
  if (parseOptionalNumber(state.maxPbv) !== undefined) count += 1;
  if (parseOptionalNumber(state.minRoe) !== undefined) count += 1;
  if (parseOptionalNumber(state.maxDer) !== undefined) count += 1;
  if (parseOptionalNumber(state.minDividendYield) !== undefined) count += 1;
  if (state.onlyFca) count += 1;
  return count;
}
