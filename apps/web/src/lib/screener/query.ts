import type {
  RiskTier,
  ScreenerItem,
  ScreenerQueryParams,
  ScreenerResponse,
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

function isFcaIssuer(item: ScreenerItem): boolean {
  if (item.special_notations.length > 0) return true;
  return (item.listing_board ?? "").toLowerCase().includes("fca");
}

function compareNullable(
  a: string | number | null,
  b: string | number | null,
  dir: SortDirection,
): number {
  if (a === null && b === null) return 0;
  if (a === null) return 1; // NULLS LAST
  if (b === null) return -1;
  if (typeof a === "string" && typeof b === "string") {
    return dir === "asc" ? a.localeCompare(b) : b.localeCompare(a);
  }
  const diff = Number(a) - Number(b);
  return dir === "asc" ? diff : -diff;
}

/**
 * Pure TypeScript filter/sort/pagination engine matching `GET /v1/screener` SQL semantics
 * (used when the frontend falls back gracefully to the offline IDX demo snapshot).
 */
export function applyLocalScreenerQuery(
  sourceItems: readonly ScreenerItem[],
  params: ScreenerQueryParams,
): ScreenerResponse {
  const sectors = Array.from(
    new Set(
      sourceItems
        .map((item) => item.sector)
        .filter((s): s is string => typeof s === "string" && s.length > 0),
    ),
  ).sort((a, b) => a.localeCompare(b));

  const queryText = params.q?.trim().toLowerCase() ?? "";
  const filtered = sourceItems.filter((item) => {
    if (queryText) {
      const hay = `${item.ticker} ${item.company_name}`.toLowerCase();
      if (!hay.includes(queryText)) return false;
    }
    if (params.sector && item.sector !== params.sector) return false;
    if (params.risk_tier && item.risk_tier !== params.risk_tier) return false;
    if (
      params.min_per !== undefined &&
      (item.per_ttm === null || item.per_ttm < params.min_per)
    ) {
      return false;
    }
    if (
      params.max_per !== undefined &&
      (item.per_ttm === null || item.per_ttm > params.max_per)
    ) {
      return false;
    }
    if (
      params.min_pbv !== undefined &&
      (item.pbv === null || item.pbv < params.min_pbv)
    ) {
      return false;
    }
    if (
      params.max_pbv !== undefined &&
      (item.pbv === null || item.pbv > params.max_pbv)
    ) {
      return false;
    }
    if (
      params.min_roe !== undefined &&
      (item.roe_pct === null || item.roe_pct < params.min_roe)
    ) {
      return false;
    }
    if (
      params.max_der !== undefined &&
      (item.der === null || item.der > params.max_der)
    ) {
      return false;
    }
    if (
      params.min_dividend_yield !== undefined &&
      (item.dividend_yield_pct === null ||
        item.dividend_yield_pct < params.min_dividend_yield)
    ) {
      return false;
    }
    if (params.only_fca === true && !isFcaIssuer(item)) {
      return false;
    }
    return true;
  });

  const sortBy: ScreenerSortKey = params.sort_by ?? "market_cap_idr";
  const sortDir: SortDirection = params.sort_dir ?? "desc";

  const sorted = [...filtered].sort((a, b) => {
    const cmp = compareNullable(a[sortBy], b[sortBy], sortDir);
    if (cmp !== 0) return cmp;
    return a.ticker.localeCompare(b.ticker);
  });

  const pageSize = Math.max(1, Math.min(100, params.page_size ?? 25));
  const total = sorted.length;
  const totalPages = total > 0 ? Math.ceil(total / pageSize) : 0;
  const page = Math.max(1, params.page ?? 1);
  const start = (page - 1) * pageSize;
  const pagedItems = sorted.slice(start, start + pageSize);

  const firstItem = sourceItems[0];
  return {
    items: pagedItems,
    total,
    page,
    page_size: pageSize,
    total_pages: totalPages,
    sectors,
    as_of_date: firstItem?.as_of_date ?? null,
    model_version: firstItem?.model_version ?? null,
  };
}
