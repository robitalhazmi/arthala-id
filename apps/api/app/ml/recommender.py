"""v2 Personalized Stock Screener & Portfolio Risk Recommender (Task 6.3).

Implements Section 6.3 of ``docs/Implementation_Plan.md`` and ``docs/Task.md`` §6.3:
- Analyzes a user's IDX watchlist for sector concentration (Herfindahl-Hirschman Index,
  dominant sector weight, diversification score) and aggregate ML distress / yield / ROE profile.
- Ranks non-watched, healthy IDX dividend & value candidates using a 5D cosine-similarity
  target preference vector (solvency safety, dividend income, value attractiveness, ROE
  profitability, and v1.5 dividend durability) blended with real-time sector diversification
  gain (projected HHI reduction).
- Runs in pure Python + math over Neon serving snapshots (``+0 MiB`` extra Coolify VPS RAM).
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from prometheus_client import Counter

from apps.api.app.core.db import ApiRepositoryProtocol, normalize_ticker_symbol
from apps.api.app.schemas.api import (
    ConcentrationTier,
    DividendSafetyTier,
    PortfolioRecommendationsResponse,
    PortfolioRiskProfile,
    RecommendationSource,
    RecommendedCandidateItem,
    RiskProfile,
    RiskTier,
    SectorExposureItem,
)

API_RECOMMENDATIONS_TOTAL = Counter(
    "arthala_api_portfolio_recommendations_total",
    "Total v2 portfolio risk & diversification recommendation requests served",
    labelnames=("risk_profile", "source"),
)

# 5D target preference vectors:
# (solvency_safety, dividend_income, value_attractiveness, profitability_roe, dividend_durability)
_PROFILE_TARGET_VECTORS: dict[RiskProfile, tuple[float, float, float, float, float]] = {
    "CONSERVATIVE": (1.00, 0.65, 0.70, 0.75, 1.00),
    "BALANCED": (0.90, 0.80, 0.85, 0.80, 0.85),
    "INCOME": (0.80, 1.00, 0.75, 0.65, 0.95),
    "GROWTH": (0.75, 0.45, 0.75, 1.00, 0.65),
}


def _clamp(val: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, val))


def _opt_float(val: Any) -> float | None:
    if val is None:
        return None
    try:
        parsed = float(val)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _opt_risk_tier(val: Any) -> RiskTier | None:
    raw = str(val).strip().upper() if val is not None else ""
    if raw == "SAFE":
        return "SAFE"
    if raw == "WATCH":
        return "WATCH"
    if raw == "HIGH_RISK":
        return "HIGH_RISK"
    return None


def _opt_dividend_safety_tier(val: Any) -> DividendSafetyTier | None:
    raw = str(val).strip().upper() if val is not None else ""
    if raw == "SAFE":
        return "SAFE"
    if raw == "WATCH":
        return "WATCH"
    if raw == "AT_RISK":
        return "AT_RISK"
    return None


def _mean_or_none(values: Sequence[float | None]) -> float | None:
    clean = [v for v in values if v is not None and math.isfinite(v)]
    if not clean:
        return None
    return round(sum(clean) / len(clean), 4)


def _cosine_similarity(
    a: tuple[float, float, float, float, float],
    b: tuple[float, float, float, float, float],
) -> float:
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    norm_a = math.sqrt(sum(x * x for x in a))
    norm_b = math.sqrt(sum(y * y for y in b))
    if norm_a <= 1e-12 or norm_b <= 1e-12:
        return 0.0
    return _clamp(dot / (norm_a * norm_b), 0.0, 1.0)


def _compute_hhi(sector_counts: Mapping[str, int]) -> float:
    total = sum(sector_counts.values())
    if total <= 0:
        return 0.0
    return sum((cnt / total) ** 2 for cnt in sector_counts.values())


def _is_fca_issuer(row: Mapping[str, Any]) -> bool:
    notations = row.get("special_notations") or []
    board = str(row.get("listing_board") or "").strip().lower()
    return bool(notations) or board == "watchlist"


def _extract_feature_vector(
    row: Mapping[str, Any],
    *,
    div_tier: DividendSafetyTier | None,
    div_cut_prob: float | None,
) -> tuple[float, float, float, float, float]:
    """Map an IDX issuer's live fundamentals & v1/v1.5 ML scores into a 5D ``[0, 1]`` vector."""
    distress_prob = _opt_float(row.get("distress_prob"))
    risk_tier = _opt_risk_tier(row.get("risk_tier"))
    altman_z = _opt_float(row.get("altman_z_score"))
    div_yield = _opt_float(row.get("dividend_yield_pct"))
    per = _opt_float(row.get("per_ttm"))
    pbv = _opt_float(row.get("pbv"))
    roe = _opt_float(row.get("roe_pct"))

    # 1. Solvency safety [0, 1]
    if distress_prob is not None:
        solvency = _clamp(1.0 - distress_prob, 0.0, 1.0)
    elif risk_tier == "SAFE":
        solvency = 0.90
    elif risk_tier == "WATCH":
        solvency = 0.55
    elif risk_tier == "HIGH_RISK":
        solvency = 0.10
    else:
        solvency = 0.50
    if altman_z is not None and altman_z >= 3.0:
        solvency = min(1.0, solvency + 0.04)

    # 2. Dividend income [0, 1] (saturates at 10% yield to avoid chasing unsustainable yield traps)
    income = _clamp((div_yield or 0.0) / 10.0, 0.0, 1.0)

    # 3. Value attractiveness [0, 1] combining earnings multiple (PER) and book multiple (PBV)
    val_parts: list[float] = []
    if per is not None and per > 0.0:
        val_parts.append(_clamp((25.0 - per) / 20.0, 0.0, 1.0))
    if pbv is not None and pbv > 0.0:
        val_parts.append(_clamp((4.5 - pbv) / 4.0, 0.0, 1.0))
    value_score = sum(val_parts) / len(val_parts) if val_parts else 0.45

    # 4. Profitability ROE [0, 1]
    profitability = _clamp((roe or 0.0) / 25.0, 0.0, 1.0)

    # 5. v1.5 Dividend durability [0, 1]
    if div_cut_prob is not None:
        durability = _clamp(1.0 - div_cut_prob, 0.0, 1.0)
    elif div_tier == "SAFE":
        durability = 0.90
    elif div_tier == "WATCH":
        durability = 0.55
    elif div_tier == "AT_RISK":
        durability = 0.15
    else:
        durability = 0.55 if (div_yield or 0.0) > 0.0 else 0.30

    return (solvency, income, value_score, profitability, durability)


def _index_dividend_safety(
    dividend_rows: Sequence[Mapping[str, Any]],
) -> dict[str, tuple[DividendSafetyTier | None, float | None]]:
    """Build per-ticker latest v1.5 dividend safety lookup from calendar rows."""
    lookup: dict[str, tuple[DividendSafetyTier | None, float | None]] = {}
    for row in dividend_rows:
        tkr = normalize_ticker_symbol(str(row.get("ticker") or ""))
        if not tkr or tkr in lookup:
            continue
        tier = _opt_dividend_safety_tier(row.get("dividend_safety_tier"))
        cut_prob = _opt_float(row.get("dividend_cut_prob"))
        if tier is not None or cut_prob is not None:
            lookup[tkr] = (tier, cut_prob)
    return lookup


def _analyze_portfolio_profile(
    watched_rows: Sequence[Mapping[str, Any]],
) -> tuple[PortfolioRiskProfile, dict[str, int]]:
    """Compute sector weights, HHI concentration index, diversification score & EN/ID summary."""
    watched_count = len(watched_rows)
    risk_counts: dict[str, int] = {"SAFE": 0, "WATCH": 0, "HIGH_RISK": 0}

    if watched_count == 0:
        profile = PortfolioRiskProfile(
            watched_count=0,
            sector_count=0,
            hhi_index=0.0,
            diversification_score=0.0,
            concentration_tier="EMPTY",
            dominant_sector=None,
            dominant_sector_weight_pct=0.0,
            avg_distress_prob=None,
            avg_dividend_yield_pct=None,
            avg_roe_pct=None,
            avg_per_ttm=None,
            avg_pbv=None,
            risk_tier_counts=risk_counts,
            sector_breakdown=[],
            summary_en=(
                "No watched tickers yet. Start with high-conviction SAFE IDX dividend & value "
                "leaders below across multiple sectors."
            ),
            summary_id=(
                "Belum ada emiten di watchlist. Mulai dari saham dividen & value BEI kategori "
                "SAFE lintas sektor di bawah ini."
            ),
        )
        return profile, {}

    sector_tickers: dict[str, list[str]] = {}
    for row in watched_rows:
        sec = str(row.get("sector") or "Unclassified").strip() or "Unclassified"
        tkr = normalize_ticker_symbol(str(row.get("ticker") or ""))
        sector_tickers.setdefault(sec, []).append(tkr)
        tier = _opt_risk_tier(row.get("risk_tier"))
        if tier is not None:
            risk_counts[tier] += 1

    sector_counts = {sec: len(tkrs) for sec, tkrs in sector_tickers.items()}
    hhi = round(_compute_hhi(sector_counts), 4)

    breakdown = [
        SectorExposureItem(
            sector=sec,
            count=len(tkrs),
            weight_pct=round((len(tkrs) / watched_count) * 100.0, 1),
            tickers=sorted(tkrs),
        )
        for sec, tkrs in sorted(
            sector_tickers.items(),
            key=lambda item: (-len(item[1]), item[0]),
        )
    ]
    dominant = breakdown[0]

    if hhi >= 0.50 or dominant.weight_pct >= 60.0:
        conc_tier: ConcentrationTier = "HIGH"
    elif hhi >= 0.30 or dominant.weight_pct >= 45.0:
        conc_tier = "MODERATE"
    else:
        conc_tier = "WELL_DIVERSIFIED"

    avg_distress = _mean_or_none([_opt_float(r.get("distress_prob")) for r in watched_rows])
    avg_yield = _mean_or_none([_opt_float(r.get("dividend_yield_pct")) for r in watched_rows])
    avg_roe = _mean_or_none([_opt_float(r.get("roe_pct")) for r in watched_rows])
    avg_per = _mean_or_none(
        [
            v
            for v in (_opt_float(r.get("per_ttm")) for r in watched_rows)
            if v is not None and v > 0.0
        ]
    )
    avg_pbv = _mean_or_none(
        [v for v in (_opt_float(r.get("pbv")) for r in watched_rows) if v is not None and v > 0.0]
    )

    # Diversification score (0-100): 70 pts effective sector breadth (1/HHI) + 30 pts ML solvency.
    eff_sectors = 1.0 / max(hhi, 0.01)
    sector_pts = 70.0 * _clamp((eff_sectors - 1.0) / 3.0, 0.0, 1.0)
    distress_pen = avg_distress if avg_distress is not None else 0.15
    safety_pts = 30.0 * _clamp(1.0 - distress_pen, 0.0, 1.0)
    div_score = round(_clamp(sector_pts + safety_pts, 0.0, 100.0), 1)

    high_risk_cnt = risk_counts["HIGH_RISK"]
    if conc_tier == "HIGH":
        summary_en = (
            f"High {dominant.sector} concentration ({dominant.weight_pct:.0f}% across "
            f"{dominant.count}/{watched_count} tickers, HHI {hhi:.2f}). Adding SAFE non-"
            f"{dominant.sector} dividend/value issuers reduces single-sector risk."
        )
        summary_id = (
            f"Konsentrasi sektor {dominant.sector} tinggi ({dominant.weight_pct:.0f}% pada "
            f"{dominant.count}/{watched_count} emiten, HHI {hhi:.2f}). Menambahkan saham "
            f"dividen/value SAFE di luar {dominant.sector} menurunkan risiko sektor tunggal."
        )
    elif conc_tier == "MODERATE":
        summary_en = (
            f"Moderate concentration led by {dominant.sector} ({dominant.weight_pct:.0f}%, "
            f"HHI {hhi:.2f}). Expanding into underrepresented IDX sectors further balances yield "
            "and downside protection."
        )
        summary_id = (
            f"Konsentrasi moderat dipimpin sektor {dominant.sector} ({dominant.weight_pct:.0f}%, "
            f"HHI {hhi:.2f}). Menambah emiten dari sektor BEI lain memperkokoh keseimbangan "
            "dividen dan ketahanan risiko."
        )
    else:
        summary_en = (
            f"Well-diversified across {len(breakdown)} IDX sectors (HHI {hhi:.2f}, top sector "
            f"{dominant.sector} at {dominant.weight_pct:.0f}%). Candidates below strengthen "
            "dividend quality and valuation balance."
        )
        summary_id = (
            f"Terdiversifikasi baik di {len(breakdown)} sektor BEI (HHI {hhi:.2f}, sektor terbesar "
            f"{dominant.sector} {dominant.weight_pct:.0f}%). Kandidat di bawah memperkuat "
            "kualitas dividen dan valuasi."
        )

    if high_risk_cnt > 0:
        summary_en += f" Alert: {high_risk_cnt} watched ticker(s) flagged HIGH_RISK."
        summary_id += f" Peringatan: {high_risk_cnt} emiten watchlist berstatus HIGH_RISK."

    profile = PortfolioRiskProfile(
        watched_count=watched_count,
        sector_count=len(breakdown),
        hhi_index=hhi,
        diversification_score=div_score,
        concentration_tier=conc_tier,
        dominant_sector=dominant.sector,
        dominant_sector_weight_pct=dominant.weight_pct,
        avg_distress_prob=avg_distress,
        avg_dividend_yield_pct=avg_yield,
        avg_roe_pct=avg_roe,
        avg_per_ttm=avg_per,
        avg_pbv=avg_pbv,
        risk_tier_counts=risk_counts,
        sector_breakdown=breakdown,
        summary_en=summary_en,
        summary_id=summary_id,
    )
    return profile, sector_counts


def _build_personalized_target_vector(
    risk_profile: RiskProfile,
    watched_rows: Sequence[Mapping[str, Any]],
    dividend_lookup: Mapping[str, tuple[DividendSafetyTier | None, float | None]],
) -> tuple[float, float, float, float, float]:
    """Blend explicit investor risk profile (70%) with safe-holdings preference centroid (30%)."""
    base = _PROFILE_TARGET_VECTORS[risk_profile]
    safe_watched = [r for r in watched_rows if _opt_risk_tier(r.get("risk_tier")) != "HIGH_RISK"]
    if not safe_watched:
        return base

    vecs = []
    for row in safe_watched:
        tkr = normalize_ticker_symbol(str(row.get("ticker") or ""))
        d_tier, d_prob = dividend_lookup.get(tkr, (None, None))
        vecs.append(_extract_feature_vector(row, div_tier=d_tier, div_cut_prob=d_prob))

    n = float(len(vecs))
    centroid = (
        sum(v[0] for v in vecs) / n,
        sum(v[1] for v in vecs) / n,
        sum(v[2] for v in vecs) / n,
        sum(v[3] for v in vecs) / n,
        sum(v[4] for v in vecs) / n,
    )
    return (
        0.70 * base[0] + 0.30 * centroid[0],
        0.70 * base[1] + 0.30 * centroid[1],
        0.70 * base[2] + 0.30 * centroid[2],
        0.70 * base[3] + 0.30 * centroid[3],
        0.70 * base[4] + 0.30 * centroid[4],
    )


def _build_candidate_reasons(
    *,
    sector: str,
    dominant_sector: str | None,
    diversifies_sector: bool,
    projected_hhi_delta: float,
    div_yield: float | None,
    per: float | None,
    pbv: float | None,
    roe: float | None,
    risk_tier: RiskTier | None,
    distress_prob: float | None,
    div_tier: DividendSafetyTier | None,
    div_cut_prob: float | None,
) -> tuple[list[str], list[str]]:
    reasons_en: list[str] = []
    reasons_id: list[str] = []

    if diversifies_sector and dominant_sector is not None and projected_hhi_delta > 0.005:
        reasons_en.append(
            f"Adds {sector} exposure outside {dominant_sector} "
            f"(cuts portfolio HHI by {projected_hhi_delta:.2f})"
        )
        reasons_id.append(
            f"Menambah diversifikasi sektor {sector} di luar {dominant_sector} "
            f"(menurunkan HHI {projected_hhi_delta:.2f})"
        )
    elif diversifies_sector:
        reasons_en.append(f"Introduces underrepresented {sector} sector exposure")
        reasons_id.append(f"Menambah eksposur sektor {sector} yang belum terwakili")

    metric_bits_en: list[str] = []
    metric_bits_id: list[str] = []
    if div_yield is not None and div_yield >= 3.0:
        metric_bits_en.append(f"{div_yield:.1f}% yield")
        metric_bits_id.append(f"yield {div_yield:.1f}%")
    if per is not None and 0.0 < per <= 18.0:
        metric_bits_en.append(f"PER {per:.1f}x")
        metric_bits_id.append(f"PER {per:.1f}x")
    if pbv is not None and 0.0 < pbv <= 3.0:
        metric_bits_en.append(f"PBV {pbv:.2f}x")
        metric_bits_id.append(f"PBV {pbv:.2f}x")
    if roe is not None and roe >= 14.0:
        metric_bits_en.append(f"ROE {roe:.1f}%")
        metric_bits_id.append(f"ROE {roe:.1f}%")
    if metric_bits_en:
        reasons_en.append(f"Strong value & income profile ({', '.join(metric_bits_en[:3])})")
        reasons_id.append(f"Profil valuasi & dividen solid ({', '.join(metric_bits_id[:3])})")

    if risk_tier == "SAFE":
        prob_str = f" ({distress_prob * 100.0:.1f}% distress)" if distress_prob is not None else ""
        div_bit_en = ""
        div_bit_id = ""
        if div_tier == "SAFE":
            cut_str = f", {div_cut_prob * 100.0:.1f}% cut risk" if div_cut_prob is not None else ""
            div_bit_en = f" & SAFE dividend durability{cut_str}"
            div_bit_id = f" & dividen AMAN{cut_str.replace('cut risk', 'risiko pangkas')}"
        reasons_en.append(f"SAFE financial solvency{prob_str}{div_bit_en}")
        reasons_id.append(f"Solvabilitas keuangan AMAN{prob_str}{div_bit_id}")
    elif risk_tier == "WATCH":
        reasons_en.append("WATCH risk tier — review SHAP risk drivers before sizing")
        reasons_id.append("Tingkat risiko WASPADA — tinjau faktor SHAP sebelum alokasi")

    if not reasons_en:
        reasons_en.append(f"Balanced fundamental alignment within {sector}")
        reasons_id.append(f"Kesesuaian fundamental seimbang di sektor {sector}")

    return reasons_en[:3], reasons_id[:3]


def recommend_for_watchlist(
    *,
    watched_tickers: Sequence[str],
    universe_rows: Sequence[Mapping[str, Any]],
    dividend_rows: Sequence[Mapping[str, Any]] = (),
    risk_profile: RiskProfile = "BALANCED",
    limit: int = 5,
    source: RecommendationSource = "watchlist",
) -> PortfolioRecommendationsResponse:
    """Analyze watched IDX tickers and recommend diversifying dividend/value candidates."""
    norm_watched_order: list[str] = []
    seen_watched: set[str] = set()
    for raw_tkr in watched_tickers:
        norm = normalize_ticker_symbol(raw_tkr)
        if norm and norm not in seen_watched:
            seen_watched.add(norm)
            norm_watched_order.append(norm)

    universe_by_ticker: dict[str, Mapping[str, Any]] = {}
    for row in universe_rows:
        tkr = normalize_ticker_symbol(str(row.get("ticker") or ""))
        if tkr:
            universe_by_ticker[tkr] = row

    watched_rows = [universe_by_ticker[t] for t in norm_watched_order if t in universe_by_ticker]
    dividend_lookup = _index_dividend_safety(dividend_rows)
    portfolio_profile, sector_counts = _analyze_portfolio_profile(watched_rows)

    watched_count = portfolio_profile.watched_count
    current_hhi = portfolio_profile.hhi_index
    target_vec = _build_personalized_target_vector(risk_profile, watched_rows, dividend_lookup)

    scored_candidates: list[RecommendedCandidateItem] = []
    for tkr, row in universe_by_ticker.items():
        if tkr in seen_watched:
            continue

        risk_tier = _opt_risk_tier(row.get("risk_tier"))
        # Never recommend distressed HIGH_RISK or FCA Special Monitoring traps as diversifiers.
        if risk_tier == "HIGH_RISK" or _is_fca_issuer(row):
            continue

        sector = str(row.get("sector") or "Unclassified").strip() or "Unclassified"
        div_tier, div_cut_prob = dividend_lookup.get(tkr, (None, None))
        cand_vec = _extract_feature_vector(row, div_tier=div_tier, div_cut_prob=div_cut_prob)

        cos_sim = _cosine_similarity(target_vec, cand_vec)
        quality_mag = _clamp(
            math.sqrt(sum(v * v for v in cand_vec)) / math.sqrt(float(len(cand_vec))),
            0.0,
            1.0,
        )
        profile_fit = 0.55 * cos_sim + 0.45 * quality_mag

        # Sector diversification & exact projected HHI improvement.
        if watched_count == 0:
            projected_hhi = 1.0
            projected_hhi_delta = 0.0
            diversifies_sector = True
            div_gain = 1.0
        else:
            next_counts = dict(sector_counts)
            next_counts[sector] = next_counts.get(sector, 0) + 1
            projected_hhi = round(_compute_hhi(next_counts), 4)
            projected_hhi_delta = round(current_hhi - projected_hhi, 4)
            existing_weight = sector_counts.get(sector, 0) / watched_count
            diversifies_sector = sector not in sector_counts
            div_gain = 1.0 if diversifies_sector else _clamp(1.0 - existing_weight, 0.0, 0.65)

        distress_prob = _opt_float(row.get("distress_prob"))
        safety_fit = _clamp(1.0 - (distress_prob if distress_prob is not None else 0.15), 0.0, 1.0)
        if risk_tier == "WATCH":
            safety_fit *= 0.60
        if div_tier == "AT_RISK":
            safety_fit *= 0.65

        if watched_count == 0:
            raw_score = 100.0 * (0.68 * profile_fit + 0.32 * safety_fit)
        else:
            raw_score = 100.0 * (0.45 * profile_fit + 0.35 * div_gain + 0.20 * safety_fit)
        match_score = round(_clamp(raw_score, 0.0, 100.0), 1)

        div_yield = _opt_float(row.get("dividend_yield_pct"))
        per = _opt_float(row.get("per_ttm"))
        pbv = _opt_float(row.get("pbv"))
        roe = _opt_float(row.get("roe_pct"))

        reasons_en, reasons_id = _build_candidate_reasons(
            sector=sector,
            dominant_sector=portfolio_profile.dominant_sector,
            diversifies_sector=diversifies_sector,
            projected_hhi_delta=projected_hhi_delta,
            div_yield=div_yield,
            per=per,
            pbv=pbv,
            roe=roe,
            risk_tier=risk_tier,
            distress_prob=distress_prob,
            div_tier=div_tier,
            div_cut_prob=div_cut_prob,
        )

        scored_candidates.append(
            RecommendedCandidateItem(
                ticker=tkr,
                company_name=str(row.get("company_name") or tkr),
                sector=sector,
                sub_sector=str(row["sub_sector"]) if row.get("sub_sector") is not None else None,
                close_price=_opt_float(row.get("close_price")),
                daily_change_pct=_opt_float(row.get("daily_change_pct")),
                per_ttm=per,
                pbv=pbv,
                roe_pct=roe,
                dividend_yield_pct=div_yield,
                altman_z_score=_opt_float(row.get("altman_z_score")),
                distress_prob=distress_prob,
                risk_tier=risk_tier,
                dividend_safety_tier=div_tier,
                dividend_cut_prob=div_cut_prob,
                match_score=match_score,
                cosine_similarity=round(cos_sim, 4),
                diversification_gain=round(div_gain, 4),
                projected_hhi=projected_hhi,
                projected_hhi_delta=projected_hhi_delta,
                diversifies_sector=diversifies_sector,
                reasons_en=reasons_en,
                reasons_id=reasons_id,
            )
        )

    scored_candidates.sort(
        key=lambda item: (
            -item.match_score,
            -item.projected_hhi_delta,
            -(item.dividend_yield_pct or 0.0),
            item.ticker,
        )
    )
    clamped_limit = max(1, min(limit, 20))
    API_RECOMMENDATIONS_TOTAL.labels(risk_profile=risk_profile, source=source).inc()

    return PortfolioRecommendationsResponse(
        risk_profile=risk_profile,
        source=source,
        analyzed_tickers=[normalize_ticker_symbol(str(r["ticker"])) for r in watched_rows],
        universe_size=len(universe_by_ticker),
        portfolio_profile=portfolio_profile,
        recommendations=scored_candidates[:clamped_limit],
        generated_at_utc=datetime.now(tz=UTC),
    )


async def build_portfolio_recommendations_from_repo(
    repo: ApiRepositoryProtocol,
    *,
    watched_tickers: Sequence[str],
    risk_profile: RiskProfile = "BALANCED",
    limit: int = 5,
    source: RecommendationSource = "watchlist",
) -> PortfolioRecommendationsResponse:
    """Load latest screener universe & dividend safety rows and compute recommendations."""
    universe_rows, _, _ = await repo.query_screener(
        sort_by="market_cap_idr",
        sort_dir="desc",
        page=1,
        page_size=200,
    )
    dividend_rows, _ = await repo.query_dividend_calendar(
        upcoming_only=False,
        page=1,
        page_size=200,
    )
    return recommend_for_watchlist(
        watched_tickers=watched_tickers,
        universe_rows=universe_rows,
        dividend_rows=dividend_rows,
        risk_profile=risk_profile,
        limit=limit,
        source=source,
    )
