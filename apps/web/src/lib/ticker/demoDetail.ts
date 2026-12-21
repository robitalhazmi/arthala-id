import type {
  DividendItem,
  OhlcvPoint,
  QuarterlyFinancialItem,
  ShapDriverExplanation,
  TickerDetailResponse,
} from "@/lib/api/types";
import { normalizeTicker } from "@/lib/format";
import { OFFLINE_DEMO_SCREENER_ITEMS } from "@/lib/screener/demoData";

function seededRandom(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (1664525 * state + 1013904223) >>> 0;
    return state / 0x100000000;
  };
}

function hashSymbol(symbol: string): number {
  let hash = 2166136261;
  for (let i = 0; i < symbol.length; i += 1) {
    hash ^= symbol.charCodeAt(i);
    hash = Math.imul(hash, 16777619);
  }
  return hash >>> 0;
}

function generateTradingDates(endIso: string, count: number): string[] {
  const dates: string[] = [];
  const cursor = new Date(`${endIso}T00:00:00Z`);
  while (dates.length < count) {
    const day = cursor.getUTCDay();
    if (day !== 0 && day !== 6) {
      dates.push(cursor.toISOString().slice(0, 10));
    }
    cursor.setUTCDate(cursor.getUTCDate() - 1);
  }
  return dates.reverse();
}

function buildDeterministicOhlcv(
  symbol: string,
  latestClose: number,
  baseVolume: number,
  trendDrift: number,
  asOfDate: string,
  days = 180,
): OhlcvPoint[] {
  const dates = generateTradingDates(asOfDate, days);
  const rand = seededRandom(hashSymbol(symbol) ^ 0x9e3779b9);

  // Generate raw walk backward/forward then anchor final bar to `latestClose`.
  const rawCloses: number[] = [];
  let price = latestClose / (1 + trendDrift * (days / 180));
  for (let i = 0; i < dates.length; i += 1) {
    const shock = (rand() - 0.49) * 0.026 + trendDrift / days;
    price = Math.max(50, price * (1 + shock));
    rawCloses.push(price);
  }

  const finalRaw = rawCloses[rawCloses.length - 1] ?? latestClose;
  const scale = finalRaw > 0 ? latestClose / finalRaw : 1;

  const series: OhlcvPoint[] = [];
  let prevClose = Math.round((rawCloses[0] ?? latestClose) * scale);

  for (let i = 0; i < dates.length; i += 1) {
    const tradeDate = dates[i]!;
    const close = Math.max(50, Math.round((rawCloses[i] ?? latestClose) * scale));
    const open = i === 0 ? close : Math.max(50, Math.round(prevClose * (1 + (rand() - 0.5) * 0.008)));
    const spread = 1 + rand() * 0.018;
    const high = Math.max(open, close, Math.round(Math.max(open, close) * spread));
    const low = Math.max(50, Math.min(open, close, Math.round(Math.min(open, close) / spread)));
    const volMultiplier = 0.65 + rand() * 0.95 + (Math.abs(close - prevClose) / Math.max(prevClose, 1)) * 12;
    const volume = Math.max(100_000, Math.round(baseVolume * volMultiplier));
    const dailyChangePct = prevClose > 0 ? Number((((close - prevClose) / prevClose) * 100).toFixed(2)) : 0;

    series.push({
      trade_date: tradeDate,
      open,
      high,
      low,
      close,
      volume,
      daily_change_pct: dailyChangePct,
    });
    prevClose = close;
  }

  return series;
}

function buildQuarterlyHistory(
  isHighRisk: boolean,
  isWatch: boolean,
  marketCapIdr: number,
  roePct: number,
  ttmEps: number,
): QuarterlyFinancialItem[] {
  const quarters: Array<{ year: number; quarter: number; filing: string }> = [
    { year: 2024, quarter: 4, filing: "2025-03-14" },
    { year: 2025, quarter: 1, filing: "2025-04-30" },
    { year: 2025, quarter: 2, filing: "2025-07-31" },
    { year: 2025, quarter: 3, filing: "2025-10-30" },
    { year: 2025, quarter: 4, filing: "2026-03-16" },
    { year: 2026, quarter: 1, filing: "2026-04-29" },
    { year: 2026, quarter: 2, filing: "2026-07-30" },
    { year: 2026, quarter: 3, filing: "2026-10-29" },
  ];

  const baseRev = Math.max(1_800_000_000_000, marketCapIdr * 0.022);
  const baseAssets = Math.max(18_000_000_000_000, marketCapIdr * 0.72);
  const baseEps = ttmEps / 4;

  return quarters.map((q, idx) => {
    const step = idx / (quarters.length - 1);
    const revScale = isHighRisk
      ? 1.18 - step * 0.42
      : isWatch
        ? 1.06 - step * 0.14
        : 0.86 + step * 0.22;
    const seasonality = q.quarter === 4 ? 1.06 : q.quarter === 1 ? 0.96 : 1.0;
    const revenue = Math.round(baseRev * revScale * seasonality);

    const netMargin = isHighRisk
      ? -0.11 - step * 0.12
      : isWatch
        ? 0.11 - step * 0.03
        : Math.min(0.36, Math.max(0.12, (roePct / 100) * 1.15));
    const netIncome = Math.round(revenue * netMargin);

    const ocf = isHighRisk
      ? Math.round(netIncome * 1.35 - revenue * 0.08)
      : isWatch
        ? Math.round(netIncome * 0.82)
        : Math.round(netIncome * 1.16);

    const assets = Math.round(baseAssets * (isHighRisk ? 1.04 - step * 0.12 : 0.92 + step * 0.12));
    const liabRatio = isHighRisk ? 0.92 : isWatch ? 0.62 : 0.46;
    const liabilities = Math.round(assets * liabRatio);
    const equity = Math.max(1, assets - liabilities);
    const stDebt = Math.round(liabilities * (isHighRisk ? 0.48 : 0.16));
    const eps = Number((baseEps * revScale * seasonality).toFixed(2));

    return {
      fiscal_year: q.year,
      fiscal_quarter: q.quarter,
      revenue_idr: revenue,
      net_income_idr: netIncome,
      operating_cf_idr: ocf,
      total_assets_idr: assets,
      total_liabilities_idr: liabilities,
      total_equity_idr: equity,
      short_term_debt_idr: stDebt,
      eps,
      filing_date: q.filing,
    };
  });
}

function buildBilingualShap(
  riskTier: "SAFE" | "WATCH" | "HIGH_RISK",
  altmanZ: number,
  beneishM: number,
  roePct: number,
  isBank: boolean,
): { en: ShapDriverExplanation[]; id: ShapDriverExplanation[] } {
  if (riskTier === "HIGH_RISK") {
    return {
      en: [
        {
          feature: "altman_z_score",
          label: "Altman Z-Score",
          feature_value: altmanZ,
          formatted_value: altmanZ.toFixed(2),
          shap_value: 1.42,
          direction: "increases_risk",
          impact_magnitude: "high",
          reason: `Weak Altman Z-Score (${altmanZ.toFixed(2)}): severe balance-sheet solvency pressure below the 1.81 distress cutoff.`,
        },
        {
          feature: "accruals_ratio",
          label: "Accruals Ratio",
          feature_value: 0.19,
          formatted_value: "0.19",
          shap_value: 0.78,
          direction: "increases_risk",
          impact_magnitude: "high",
          reason: "Elevated positive accruals (0.19): reported earnings are unsupported by operating cash inflows.",
        },
        {
          feature: "beneish_m_score",
          label: "Beneish M-Score",
          feature_value: beneishM,
          formatted_value: beneishM.toFixed(2),
          shap_value: 0.54,
          direction: "increases_risk",
          impact_magnitude: "medium",
          reason: `Beneish M-Score (${beneishM.toFixed(2)}) exceeds the -1.78 threshold, flagging elevated accounting anomaly risk.`,
        },
      ],
      id: [
        {
          feature: "altman_z_score",
          label: "Altman Z-Score",
          feature_value: altmanZ,
          formatted_value: altmanZ.toFixed(2),
          shap_value: 1.42,
          direction: "increases_risk",
          impact_magnitude: "high",
          reason: `Altman Z-Score lemah (${altmanZ.toFixed(2)}): tekanan solvabilitas neraca berat di bawah ambang batas tekanan 1,81.`,
        },
        {
          feature: "accruals_ratio",
          label: "Rasio Akrual",
          feature_value: 0.19,
          formatted_value: "0,19",
          shap_value: 0.78,
          direction: "increases_risk",
          impact_magnitude: "high",
          reason: "Rasio akrual positif tinggi (0,19): laba akuntansi tidak didukung arus kas operasi yang memadai.",
        },
        {
          feature: "beneish_m_score",
          label: "Beneish M-Score",
          feature_value: beneishM,
          formatted_value: beneishM.toFixed(2),
          shap_value: 0.54,
          direction: "increases_risk",
          impact_magnitude: "medium",
          reason: `Beneish M-Score (${beneishM.toFixed(2)}) melewati ambang -1,78, menandakan sinyal anomali akuntansi yang meningkat.`,
        },
      ],
    };
  }

  if (riskTier === "WATCH") {
    return {
      en: [
        {
          feature: "net_inc_growth_yoy_pct",
          label: "Net Income Growth (YoY)",
          feature_value: -24.8,
          formatted_value: "-24.8%",
          shap_value: 0.62,
          direction: "increases_risk",
          impact_magnitude: "high",
          reason: "Contracting YoY net income (-24.8%) weighs on near-term earnings durability.",
        },
        {
          feature: "altman_z_score",
          label: "Altman Z-Score",
          feature_value: altmanZ,
          formatted_value: altmanZ.toFixed(2),
          shap_value: 0.31,
          direction: "increases_risk",
          impact_magnitude: "medium",
          reason: `Altman Z-Score (${altmanZ.toFixed(2)}) sits inside the 1.81–2.99 grey zone; monitor leverage trajectory.`,
        },
        {
          feature: "beneish_m_score",
          label: "Beneish M-Score",
          feature_value: beneishM,
          formatted_value: beneishM.toFixed(2),
          shap_value: -0.28,
          direction: "reduces_risk",
          impact_magnitude: "medium",
          reason: `Clean Beneish M-Score (${beneishM.toFixed(2)} <= -1.78): no material earnings manipulation signals detected.`,
        },
      ],
      id: [
        {
          feature: "net_inc_growth_yoy_pct",
          label: "Pertumbuhan Laba Bersih (YoY)",
          feature_value: -24.8,
          formatted_value: "-24,8%",
          shap_value: 0.62,
          direction: "increases_risk",
          impact_magnitude: "high",
          reason: "Kontraksi laba bersih YoY (-24,8%) menekan ketahanan profitabilitas jangka pendek.",
        },
        {
          feature: "altman_z_score",
          label: "Altman Z-Score",
          feature_value: altmanZ,
          formatted_value: altmanZ.toFixed(2),
          shap_value: 0.31,
          direction: "increases_risk",
          impact_magnitude: "medium",
          reason: `Altman Z-Score (${altmanZ.toFixed(2)}) berada di zona abu-abu 1,81–2,99; pantau tren utang kuartalan.`,
        },
        {
          feature: "beneish_m_score",
          label: "Beneish M-Score",
          feature_value: beneishM,
          formatted_value: beneishM.toFixed(2),
          shap_value: -0.28,
          direction: "reduces_risk",
          impact_magnitude: "medium",
          reason: `Beneish M-Score bersih (${beneishM.toFixed(2)} <= -1,78): tidak terdeteksi sinyal manipulasi laba material.`,
        },
      ],
    };
  }

  return {
    en: [
      {
        feature: "altman_z_score",
        label: isBank ? "Capital & Solvency Cushion (Bank-Adjusted)" : "Altman Z-Score",
        feature_value: altmanZ,
        formatted_value: altmanZ.toFixed(2),
        shap_value: -1.18,
        direction: "reduces_risk",
        impact_magnitude: "high",
        reason: isBank
          ? `Strong bank-adjusted solvency profile (${altmanZ.toFixed(2)}): structural deposit leverage is benchmarked against IDX banking peers.`
          : `Strong Altman Z-Score (${altmanZ.toFixed(2)} >= 2.99): comfortable balance-sheet solvency cushion.`,
      },
      {
        feature: "roe_pct",
        label: "Return on Equity (ROE)",
        feature_value: roePct,
        formatted_value: `${roePct.toFixed(1)}%`,
        shap_value: -0.64,
        direction: "reduces_risk",
        impact_magnitude: "high",
        reason: `Durable profitability (ROE ${roePct.toFixed(1)}%) ranks in the upper quartile of IDX sector peers.`,
      },
      {
        feature: "beneish_m_score",
        label: "Beneish M-Score",
        feature_value: beneishM,
        formatted_value: beneishM.toFixed(2),
        shap_value: -0.35,
        direction: "reduces_risk",
        impact_magnitude: "medium",
        reason: `Clean Beneish M-Score (${beneishM.toFixed(2)} <= -1.78) backed by consistent operating cash conversion.`,
      },
    ],
    id: [
      {
        feature: "altman_z_score",
        label: isBank ? "Bantalan Modal & Solvabilitas (Khusus Bank)" : "Altman Z-Score",
        feature_value: altmanZ,
        formatted_value: altmanZ.toFixed(2),
        shap_value: -1.18,
        direction: "reduces_risk",
        impact_magnitude: "high",
        reason: isBank
          ? `Profil solvabilitas perbankan sangat kuat (${altmanZ.toFixed(2)}): struktur leverage dana pihak ketiga dibandingkan secara relatif terhadap bank BEI.`
          : `Altman Z-Score kuat (${altmanZ.toFixed(2)} >= 2,99): bantalan solvabilitas neraca sangat aman.`,
      },
      {
        feature: "roe_pct",
        label: "Return on Equity (ROE)",
        feature_value: roePct,
        formatted_value: `${roePct.toFixed(1)}%`,
        shap_value: -0.64,
        direction: "reduces_risk",
        impact_magnitude: "high",
        reason: `Profitabilitas konsisten (ROE ${roePct.toFixed(1)}%) berada di kuartil atas emiten sektor BEI.`,
      },
      {
        feature: "beneish_m_score",
        label: "Beneish M-Score",
        feature_value: beneishM,
        formatted_value: beneishM.toFixed(2),
        shap_value: -0.35,
        direction: "reduces_risk",
        impact_magnitude: "medium",
        reason: `Beneish M-Score bersih (${beneishM.toFixed(2)} <= -1,78) didukung konversi laba ke arus kas operasi yang sehat.`,
      },
    ],
  };
}

function buildDemoDividends(
  ticker: string,
  closePrice: number,
  yieldPct: number,
  isHighRisk: boolean,
): DividendItem[] {
  if (isHighRisk || yieldPct <= 0) return [];
  const annualDps = Math.max(10, Math.round((closePrice * yieldPct) / 100));
  const interimDps = Math.round(annualDps * 0.28);
  const finalDps = Math.max(10, annualDps - interimDps);
  const baseId = hashSymbol(ticker) % 10000;

  return [
    {
      id: baseId + 1,
      fiscal_year: 2026,
      dividend_per_share: interimDps,
      currency: "IDR",
      cum_date: "2026-11-24",
      ex_date: "2026-11-25",
      recording_date: "2026-11-26",
      payment_date: "2026-12-11",
      payout_ratio_pct: 48.5,
      dividend_safety_tier: "SAFE",
    },
    {
      id: baseId + 2,
      fiscal_year: 2025,
      dividend_per_share: finalDps,
      currency: "IDR",
      cum_date: "2026-03-25",
      ex_date: "2026-03-26",
      recording_date: "2026-03-27",
      payment_date: "2026-04-16",
      payout_ratio_pct: 62.0,
      dividend_safety_tier: "SAFE",
    },
    {
      id: baseId + 3,
      fiscal_year: 2025,
      dividend_per_share: Math.round(interimDps * 0.92),
      currency: "IDR",
      cum_date: "2025-11-20",
      ex_date: "2025-11-21",
      recording_date: "2025-11-24",
      payment_date: "2025-12-10",
      payout_ratio_pct: 46.2,
      dividend_safety_tier: "SAFE",
    },
  ];
}

/**
 * Deterministic offline preview builder for `/ticker/[symbol]` when `arthala-api`
 * is unreachable locally. Matches `TickerDetailResponse` 1:1.
 */
export function buildOfflineTickerDetail(
  rawSymbol: string,
  days = 180,
): TickerDetailResponse {
  const ticker = normalizeTicker(rawSymbol) || "BBCA";
  const matched =
    OFFLINE_DEMO_SCREENER_ITEMS.find((row) => row.ticker === ticker) ?? {
      ...OFFLINE_DEMO_SCREENER_ITEMS[0]!,
      ticker,
      company_name: `PT ${ticker} Indonesia Tbk`,
      sector: "Industrials",
      sub_sector: "Diversified Corporates",
      special_notations: [],
      close_price: 2450,
      daily_change_pct: 0.82,
      market_cap_idr: 32_500_000_000_000,
      per_ttm: 11.4,
      pbv: 1.45,
      roe_pct: 14.8,
      der: 0.92,
      dividend_yield_pct: 4.15,
      altman_z_score: 4.12,
      beneish_m_score: -2.44,
      distress_prob: 0.115,
      risk_tier: "SAFE" as const,
    };

  const isBank = (matched.sub_sector ?? "").toLowerCase().includes("bank");
  const riskTier = matched.risk_tier ?? "SAFE";
  const isHighRisk = riskTier === "HIGH_RISK";
  const isWatch = riskTier === "WATCH";
  const closePrice = matched.close_price ?? 1000;
  const volume = matched.volume ?? 25_000_000;
  const trendDrift = isHighRisk ? -0.34 : isWatch ? -0.14 : 0.14;

  const shap = buildBilingualShap(
    riskTier,
    matched.altman_z_score ?? 3.5,
    matched.beneish_m_score ?? -2.4,
    matched.roe_pct ?? 15.0,
    isBank,
  );

  return {
    profile: {
      ticker: matched.ticker,
      company_name: matched.company_name,
      sector: matched.sector,
      sub_sector: matched.sub_sector,
      listing_board: matched.listing_board,
      special_notations: matched.special_notations,
      is_active: true,
      is_banking_sector: isBank,
    },
    latest: {
      as_of_date: matched.as_of_date,
      close_price: matched.close_price,
      daily_change_pct: matched.daily_change_pct,
      volume: matched.volume,
      market_cap_idr: matched.market_cap_idr,
      ttm_eps: matched.ttm_eps,
      per_ttm: matched.per_ttm,
      pbv: matched.pbv,
      roe_pct: matched.roe_pct,
      der: matched.der,
      rev_growth_yoy_pct: matched.rev_growth_yoy_pct,
      net_inc_growth_yoy_pct: matched.net_inc_growth_yoy_pct,
      dividend_yield_pct: matched.dividend_yield_pct,
      altman_z_score: matched.altman_z_score,
      beneish_m_score: matched.beneish_m_score,
      distress_prob: matched.distress_prob,
      risk_tier: matched.risk_tier,
      model_version: matched.model_version,
      updated_at: `${matched.as_of_date}T11:35:00Z`,
    },
    shap_top3_en: shap.en,
    shap_top3_id: shap.id,
    price_series: buildDeterministicOhlcv(
      matched.ticker,
      closePrice,
      volume,
      trendDrift,
      matched.as_of_date,
      days,
    ),
    quarterly_financials: buildQuarterlyHistory(
      isHighRisk,
      isWatch,
      matched.market_cap_idr ?? 30_000_000_000_000,
      matched.roe_pct ?? 15.0,
      matched.ttm_eps ?? 200.0,
    ),
    dividends: buildDemoDividends(
      matched.ticker,
      closePrice,
      matched.dividend_yield_pct ?? 0,
      isHighRisk,
    ),
  };
}
