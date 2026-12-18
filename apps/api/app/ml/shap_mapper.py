"""Self-contained bilingual SHAP TreeExplainer mapper for ``arthala-api`` online inference.

Kept decoupled from ``pipelines.ml`` so the Coolify ``arthala-api`` container installs only
``[dependency-groups] api`` (zero MLflow / Evidently / DuckDB / Playwright overhead) and
remains well inside the 450 MiB VPS RAM cap.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

import lightgbm as lgb
import numpy as np
import pandas as pd
import shap
from pydantic import BaseModel

MODEL_FEATURE_COLUMNS: tuple[str, ...] = (
    "is_banking_sector",
    "annualized_eps",
    "per_ttm",
    "pbv",
    "roe_pct",
    "der",
    "leverage_assets_ratio",
    "equity_to_assets_ratio",
    "rev_growth_yoy_pct",
    "net_inc_growth_yoy_pct",
    "dividend_yield_pct",
    "dividend_streak_3y",
    "accruals_ratio",
    "altman_z_score",
    "beneish_m_score",
    "short_term_debt_pressure",
    "altman_z_sector_pct",
    "roe_sector_pct",
    "der_sector_pct",
    "accruals_sector_pct",
    "beneish_m_sector_pct",
)

FORBIDDEN_FEATURE_COLUMNS: frozenset[str] = frozenset(
    {
        "is_fca_monitoring",
        "label_distress",
        "label_fca_notation",
        "label_delisting_notice",
        "label_earnings_cf_collapse",
        "label_reasons",
        "label_notations",
        "first_event_date",
        "is_label_mature",
    }
)

DEFAULT_RISK_THRESHOLDS: dict[str, float] = {
    "watch": 0.30,
    "high_risk": 0.65,
}

FormatUnit = Literal["ratio", "pct", "multiple", "score", "idr", "years", "bool", "percentile"]


@dataclass(frozen=True, slots=True)
class BilingualFeatureTemplate:
    """Bilingual (EN/ID) human-readable explanation templates for one distress feature."""

    label_en: str
    label_id: str
    unit: FormatUnit
    risk_increasing_en: str
    risk_increasing_id: str
    risk_reducing_en: str
    risk_reducing_id: str
    missing_en: str
    missing_id: str


BILINGUAL_FEATURE_TEMPLATES: dict[str, BilingualFeatureTemplate] = {
    "accruals_ratio": BilingualFeatureTemplate(
        label_en="Accruals Ratio",
        label_id="Rasio Akrual",
        unit="ratio",
        risk_increasing_en=(
            "High accruals ratio ({value}): reported profit significantly exceeds "
            "operating cash flow"
        ),
        risk_increasing_id=(
            "Rasio akrual tinggi ({value}): laba bersih jauh lebih besar dari arus kas operasi"
        ),
        risk_reducing_en=(
            "Healthy cash-flow quality ({value}): operating cash flow strongly backs "
            "reported earnings"
        ),
        risk_reducing_id=(
            "Kualitas arus kas sehat ({value}): arus kas operasi menopang laba bersih secara kuat"
        ),
        missing_en="Missing accruals ratio data increased model risk uncertainty",
        missing_id="Data rasio akrual tidak tersedia sehingga meningkatkan ketidakpastian risiko",
    ),
    "altman_z_score": BilingualFeatureTemplate(
        label_en="Altman Z-Score",
        label_id="Skor Altman Z",
        unit="score",
        risk_increasing_en=(
            "Weak Altman Z-Score ({value}): elevated solvency and balance-sheet distress pressure"
        ),
        risk_increasing_id=(
            "Skor Altman Z rendah ({value}): tekanan solvabilitas dan risiko "
            "kesulitan keuangan tinggi"
        ),
        risk_reducing_en=(
            "Strong Altman Z-Score ({value}): comfortable solvency cushion above distress zone"
        ),
        risk_reducing_id=(
            "Skor Altman Z kuat ({value}): bantalan solvabilitas aman jauh di atas zona rawan"
        ),
        missing_en="Missing Altman Z-Score components increased risk uncertainty",
        missing_id=(
            "Komponen Skor Altman Z tidak lengkap sehingga meningkatkan ketidakpastian risiko"
        ),
    ),
    "beneish_m_score": BilingualFeatureTemplate(
        label_en="Beneish M-Score",
        label_id="Skor Beneish M",
        unit="score",
        risk_increasing_en=(
            "Elevated Beneish M-Score ({value}): accounting profile signals potential "
            "earnings manipulation"
        ),
        risk_increasing_id=(
            "Skor Beneish M tinggi ({value}): pola akuntansi mengindikasikan potensi anomali laba"
        ),
        risk_reducing_en=(
            "Clean Beneish M-Score ({value}): low earnings manipulation risk across "
            "accounting indices"
        ),
        risk_reducing_id=(
            "Skor Beneish M aman ({value}): risiko manipulasi laporan keuangan tergolong rendah"
        ),
        missing_en="Incomplete Beneish M-Score history increased risk uncertainty",
        missing_id=(
            "Riwayat Skor Beneish M belum lengkap sehingga meningkatkan ketidakpastian risiko"
        ),
    ),
    "short_term_debt_pressure": BilingualFeatureTemplate(
        label_en="Short-Term Debt Pressure",
        label_id="Tekanan Utang Jangka Pendek",
        unit="multiple",
        risk_increasing_en=(
            "Severe short-term debt pressure ({value}): near-term debt exceeds cash "
            "and operating cash flow"
        ),
        risk_increasing_id=(
            "Tekanan utang jangka pendek berat ({value}): utang jatuh tempo melampaui "
            "kas dan arus kas operasi"
        ),
        risk_reducing_en=(
            "Low short-term debt pressure ({value}): cash and operating cash flow "
            "easily cover maturities"
        ),
        risk_reducing_id=(
            "Tekanan utang jangka pendek rendah ({value}): kas dan arus kas operasi "
            "mencukupi utang lancar"
        ),
        missing_en="Missing short-term debt liquidity coverage increased risk uncertainty",
        missing_id="Data rasio cakupan utang jangka pendek tidak tersedia",
    ),
    "roe_pct": BilingualFeatureTemplate(
        label_en="Return on Equity (ROE)",
        label_id="Imbal Hasil Ekuitas (ROE)",
        unit="pct",
        risk_increasing_en=(
            "Weak or negative ROE ({value}): eroding shareholder capital and poor profitability"
        ),
        risk_increasing_id=(
            "ROE lemah atau negatif ({value}): profitabilitas tertekan dan menggerus "
            "ekuitas pemegang saham"
        ),
        risk_reducing_en=(
            "Strong ROE ({value}): durable capital profitability supporting financial resilience"
        ),
        risk_reducing_id=(
            "ROE kuat ({value}): profitabilitas modal solid menopang ketahanan keuangan emiten"
        ),
        missing_en="Missing ROE data increased profitability risk uncertainty",
        missing_id="Data ROE tidak tersedia sehingga meningkatkan ketidakpastian profitabilitas",
    ),
    "der": BilingualFeatureTemplate(
        label_en="Debt-to-Equity Ratio (DER)",
        label_id="Rasio Utang terhadap Ekuitas (DER)",
        unit="multiple",
        risk_increasing_en=(
            "Strained Debt-to-Equity ratio ({value}): elevated financial leverage "
            "or negative equity"
        ),
        risk_increasing_id=(
            "Rasio DER tertekan ({value}): beban leverage tinggi atau ekuitas negatif"
        ),
        risk_reducing_en=(
            "Manageable Debt-to-Equity ratio ({value}): conservative capital structure "
            "for its sector"
        ),
        risk_reducing_id=(
            "Rasio DER terkendali ({value}): struktur permodalan sehat dan sesuai "
            "karakter sektornya"
        ),
        missing_en="Missing DER capital structure metric increased risk uncertainty",
        missing_id=(
            "Data rasio DER tidak tersedia sehingga meningkatkan ketidakpastian struktur modal"
        ),
    ),
    "leverage_assets_ratio": BilingualFeatureTemplate(
        label_en="Liabilities-to-Assets Ratio",
        label_id="Rasio Liabilitas terhadap Aset",
        unit="ratio",
        risk_increasing_en=(
            "High liabilities-to-assets ratio ({value}): minimal equity cushion "
            "against asset write-downs"
        ),
        risk_increasing_id=(
            "Rasio liabilitas terhadap aset tinggi ({value}): bantalan ekuitas sangat "
            "tipis terhadap penurunan aset"
        ),
        risk_reducing_en=(
            "Balanced liabilities-to-assets ratio ({value}): healthy balance-sheet capitalization"
        ),
        risk_reducing_id=(
            "Rasio liabilitas terhadap aset terjaga ({value}): permodalan neraca "
            "berada pada tingkat sehat"
        ),
        missing_en="Missing liabilities-to-assets ratio increased leverage uncertainty",
        missing_id="Data rasio liabilitas terhadap aset tidak tersedia",
    ),
    "equity_to_assets_ratio": BilingualFeatureTemplate(
        label_en="Equity-to-Assets Buffer",
        label_id="Bantalan Ekuitas terhadap Aset",
        unit="ratio",
        risk_increasing_en=(
            "Thin or negative equity-to-assets buffer ({value}): high insolvency vulnerability"
        ),
        risk_increasing_id=(
            "Bantalan ekuitas terhadap aset tipis/negatif ({value}): kerentanan insolvensi tinggi"
        ),
        risk_reducing_en=(
            "Solid equity-to-assets buffer ({value}): resilient capital adequacy against shocks"
        ),
        risk_reducing_id=(
            "Bantalan ekuitas terhadap aset kokoh ({value}): kecukupan modal tangguh "
            "menghadapi tekanan"
        ),
        missing_en="Missing equity buffer ratio increased capital adequacy uncertainty",
        missing_id="Data bantalan ekuitas tidak tersedia",
    ),
    "is_banking_sector": BilingualFeatureTemplate(
        label_en="Banking Sector Calibration",
        label_id="Kalibrasi Sektor Perbankan",
        unit="bool",
        risk_increasing_en=(
            "Sector calibration ({value}): non-bank corporate leverage thresholds applied"
        ),
        risk_increasing_id=(
            "Kalibrasi sektor ({value}): ambang batas leverage korporasi non-bank diterapkan"
        ),
        risk_reducing_en=(
            "Banking sector calibration ({value}): structural customer-deposit leverage "
            "adjusted for KBMI peers"
        ),
        risk_reducing_id=(
            "Kalibrasi sektor perbankan ({value}): leverage struktural dana pihak "
            "ketiga disesuaikan terhadap bank sejenis"
        ),
        missing_en="Missing sector classification prevented banking calibration",
        missing_id="Klasifikasi sektor tidak tersedia untuk kalibrasi perbankan",
    ),
    "annualized_eps": BilingualFeatureTemplate(
        label_en="Annualized EPS",
        label_id="EPS Disetahunkan",
        unit="idr",
        risk_increasing_en=(
            "Negative or depressed annualized EPS ({value}): weak per-share earnings generation"
        ),
        risk_increasing_id=(
            "EPS disetahunkan negatif atau tertekan ({value}): kemampuan mencetak "
            "laba per saham lemah"
        ),
        risk_reducing_en=(
            "Healthy annualized EPS ({value}): strong recurring earnings power per share"
        ),
        risk_reducing_id=(
            "EPS disetahunkan solid ({value}): kemampuan menghasilkan laba per saham terjaga baik"
        ),
        missing_en="Missing EPS history increased earnings quality uncertainty",
        missing_id="Data EPS tidak tersedia sehingga meningkatkan ketidakpastian kualitas laba",
    ),
    "per_ttm": BilingualFeatureTemplate(
        label_en="Price-to-Earnings (PER TTM)",
        label_id="Rasio Harga terhadap Laba (PER TTM)",
        unit="multiple",
        risk_increasing_en=(
            "Distorted or negative PER ({value}): market pricing reflects earnings stress"
        ),
        risk_increasing_id=(
            "PER negatif atau terdistorsi ({value}): valuasi pasar mencerminkan tekanan laba bersih"
        ),
        risk_reducing_en=(
            "Reasonable PER valuation ({value}): consistent positive earnings support market price"
        ),
        risk_reducing_id=(
            "Valuasi PER wajar ({value}): laba bersih positif menopang harga saham di pasar"
        ),
        missing_en="Unavailable PER multiple at filing date",
        missing_id="Rasio PER tidak tersedia pada tanggal pelaporan",
    ),
    "pbv": BilingualFeatureTemplate(
        label_en="Price-to-Book Value (PBV)",
        label_id="Rasio Harga terhadap Nilai Buku (PBV)",
        unit="multiple",
        risk_increasing_en=(
            "Distressed or negative PBV ({value}): deep discount or negative book equity"
        ),
        risk_increasing_id=(
            "PBV tertekan atau negatif ({value}): diskon nilai buku dalam atau "
            "ekuitas tercatat negatif"
        ),
        risk_reducing_en=(
            "Healthy PBV multiple ({value}): positive market confidence in book value quality"
        ),
        risk_reducing_id=(
            "Valuasi PBV sehat ({value}): pasar mengapresiasi kualitas nilai buku ekuitas emiten"
        ),
        missing_en="Unavailable PBV multiple at filing date",
        missing_id="Rasio PBV tidak tersedia pada tanggal pelaporan",
    ),
    "rev_growth_yoy_pct": BilingualFeatureTemplate(
        label_en="YoY Revenue Growth",
        label_id="Pertumbuhan Pendapatan (YoY)",
        unit="pct",
        risk_increasing_en=(
            "Contracting YoY revenue ({value}): declining core business demand and cash inflow"
        ),
        risk_increasing_id=(
            "Pendapatan menyusut secara tahunan ({value}): permintaan bisnis inti "
            "dan arus kas melemah"
        ),
        risk_reducing_en=(
            "Positive YoY revenue growth ({value}): expanding top-line scale cushions fixed costs"
        ),
        risk_reducing_id=(
            "Pertumbuhan pendapatan YoY positif ({value}): ekspansi omzet menopang "
            "beban operasional"
        ),
        missing_en="Missing prior-year revenue comparison limited YoY growth visibility",
        missing_id="Data pembanding pendapatan tahun sebelumnya belum tersedia",
    ),
    "net_inc_growth_yoy_pct": BilingualFeatureTemplate(
        label_en="YoY Net Income Growth",
        label_id="Pertumbuhan Laba Bersih (YoY)",
        unit="pct",
        risk_increasing_en=(
            "Sharp YoY net income contraction ({value}): severe earnings deterioration"
        ),
        risk_increasing_id=(
            "Penurunan tajam laba bersih tahunan ({value}): pelemahan profitabilitas "
            "yang signifikan"
        ),
        risk_reducing_en=(
            "Positive YoY net income momentum ({value}): growing bottom-line profitability"
        ),
        risk_reducing_id=(
            "Pertumbuhan laba bersih YoY positif ({value}): tren laba bersih meningkat secara sehat"
        ),
        missing_en="Missing prior-year net income comparison limited YoY trend visibility",
        missing_id="Data pembanding laba bersih tahun sebelumnya belum tersedia",
    ),
    "dividend_yield_pct": BilingualFeatureTemplate(
        label_en="Trailing 12M Dividend Yield",
        label_id="Imbal Hasil Dividen (12 Bulan)",
        unit="pct",
        risk_increasing_en=(
            "Zero or disrupted dividend yield ({value}): lack of cash distributions to shareholders"
        ),
        risk_increasing_id=(
            "Imbal hasil dividen nihil/terhenti ({value}): tidak ada distribusi kas "
            "kepada pemegang saham"
        ),
        risk_reducing_en=(
            "Consistent dividend yield ({value}): cash dividend payouts corroborate "
            "real cash generation"
        ),
        risk_reducing_id=(
            "Imbal hasil dividen konsisten ({value}): pembayaran dividen tunai "
            "membuktikan kekuatan kas riil"
        ),
        missing_en="Missing dividend yield history",
        missing_id="Riwayat imbal hasil dividen tidak tersedia",
    ),
    "dividend_streak_3y": BilingualFeatureTemplate(
        label_en="3-Year Dividend Streak",
        label_id="Konsistensi Dividen 3 Tahun",
        unit="years",
        risk_increasing_en=(
            "Broken or absent 3-year dividend streak ({value}): limited cash-return track record"
        ),
        risk_increasing_id=(
            "Konsistensi dividen 3 tahun terputus/nihil ({value}): rekam jejak "
            "pembagian kas terbatas"
        ),
        risk_reducing_en=(
            "Consistent 3-year dividend streak ({value}): sustained multi-year "
            "cash distribution discipline"
        ),
        risk_reducing_id=(
            "Dividen rutin 3 tahun berturut-turut ({value}): disiplin pembagian kas "
            "jangka panjang sangat kuat"
        ),
        missing_en="Missing multi-year dividend history",
        missing_id="Riwayat dividen multi-tahun tidak tersedia",
    ),
    "altman_z_sector_pct": BilingualFeatureTemplate(
        label_en="Altman Z Sector Percentile",
        label_id="Persentil Sektor Skor Altman Z",
        unit="percentile",
        risk_increasing_en=(
            "Bottom-tier Altman Z sector rank ({value}): weaker solvency than IDX sector peers"
        ),
        risk_increasing_id=(
            "Peringkat sektor Skor Altman Z terbawah ({value}): solvabilitas "
            "tertinggal dibanding emiten sejenis"
        ),
        risk_reducing_en=(
            "Top-tier Altman Z sector rank ({value}): superior balance-sheet strength "
            "versus sector peers"
        ),
        risk_reducing_id=(
            "Peringkat sektor Skor Altman Z teratas ({value}): ketahanan neraca unggul di sektornya"
        ),
        missing_en="Missing sector Altman Z percentile benchmark",
        missing_id="Data persentil sektor Skor Altman Z tidak tersedia",
    ),
    "roe_sector_pct": BilingualFeatureTemplate(
        label_en="ROE Sector Percentile",
        label_id="Persentil Sektor ROE",
        unit="percentile",
        risk_increasing_en=(
            "Lagging ROE sector rank ({value}): profitability trails IDX sector peers"
        ),
        risk_increasing_id=(
            "Peringkat sektor ROE rendah ({value}): profitabilitas tertinggal dari "
            "rata-rata sektor BEI"
        ),
        risk_reducing_en=(
            "Leading ROE sector rank ({value}): capital returns outperform IDX sector peers"
        ),
        risk_reducing_id=(
            "Peringkat sektor ROE unggul ({value}): imbal hasil modal melampaui emiten sejenis"
        ),
        missing_en="Missing sector ROE percentile benchmark",
        missing_id="Data persentil sektor ROE tidak tersedia",
    ),
    "der_sector_pct": BilingualFeatureTemplate(
        label_en="Leverage Sector Percentile",
        label_id="Persentil Sektor Leverage",
        unit="percentile",
        risk_increasing_en=(
            "Elevated leverage sector rank ({value}): more heavily levered than sector peers"
        ),
        risk_increasing_id=(
            "Peringkat leverage sektor tinggi ({value}): rasio utang jauh lebih "
            "tinggi dibanding kompetitor"
        ),
        risk_reducing_en=(
            "Conservative leverage sector rank ({value}): lower debt burden than sector peers"
        ),
        risk_reducing_id=(
            "Peringkat leverage sektor konservatif ({value}): beban utang lebih "
            "ringan dari kompetitor"
        ),
        missing_en="Missing sector leverage percentile benchmark",
        missing_id="Data persentil sektor leverage tidak tersedia",
    ),
    "accruals_sector_pct": BilingualFeatureTemplate(
        label_en="Accruals Sector Percentile",
        label_id="Persentil Sektor Akrual",
        unit="percentile",
        risk_increasing_en=(
            "High accruals sector rank ({value}): weaker cash conversion than IDX sector peers"
        ),
        risk_increasing_id=(
            "Peringkat akrual sektor tinggi ({value}): konversi laba menjadi kas "
            "lebih lemah dari kompetitor"
        ),
        risk_reducing_en=(
            "Low accruals sector rank ({value}): stronger cash conversion than IDX sector peers"
        ),
        risk_reducing_id=(
            "Peringkat akrual sektor rendah ({value}): konversi laba menjadi kas "
            "lebih kuat dari kompetitor"
        ),
        missing_en="Missing sector accruals percentile benchmark",
        missing_id="Data persentil sektor akrual tidak tersedia",
    ),
    "beneish_m_sector_pct": BilingualFeatureTemplate(
        label_en="Beneish M Sector Percentile",
        label_id="Persentil Sektor Beneish M",
        unit="percentile",
        risk_increasing_en=(
            "Elevated Beneish M sector rank ({value}): accounting anomaly flags exceed sector peers"
        ),
        risk_increasing_id=(
            "Peringkat sektor Beneish M tinggi ({value}): sinyal anomali akuntansi "
            "di atas rata-rata sektor"
        ),
        risk_reducing_en=(
            "Clean Beneish M sector rank ({value}): cleaner accounting profile than sector peers"
        ),
        risk_reducing_id=(
            "Peringkat sektor Beneish M bersih ({value}): profil akuntansi lebih "
            "bersih dibanding kompetitor"
        ),
        missing_en="Missing sector Beneish M percentile benchmark",
        missing_id="Data persentil sektor Beneish M tidak tersedia",
    ),
}


class ShapDriverExplanation(BaseModel):
    """Structured SHAP attribution driver matching ``mart_screener_latest`` EN/ID JSONB."""

    feature: str
    label: str
    feature_value: float | None = None
    formatted_value: str
    shap_value: float
    direction: Literal["increases_risk", "reduces_risk"]
    impact_magnitude: Literal["high", "medium", "low"]
    reason: str


def validate_feature_columns(feature_columns: Sequence[str]) -> tuple[str, ...]:
    """Reject any target-leaking column before running inference."""
    cols = tuple(feature_columns)
    leaked = sorted(set(cols) & FORBIDDEN_FEATURE_COLUMNS)
    if leaked:
        raise ValueError(f"Target leakage detected in model feature columns: {leaked}")
    return cols


def format_feature_value(
    value: float | None,
    unit: FormatUnit,
    *,
    lang: Literal["en", "id"],
) -> str:
    """Format a raw numeric feature value into concise human-readable EN or ID text."""
    if value is None or not math.isfinite(value):
        return "N/A"
    if unit == "pct":
        return f"{value:+.1f}%" if value < 0 else f"{value:.1f}%"
    if unit == "ratio":
        return f"{value:+.2f}" if value < 0 else f"{value:.2f}"
    if unit == "multiple":
        return f"{value:.2f}x"
    if unit == "score":
        return f"{value:.2f}"
    if unit == "idr":
        return f"Rp{value:,.1f}"
    if unit == "years":
        yrs = round(value)
        return f"{yrs}/3 yrs" if lang == "en" else f"{yrs}/3 thn"
    if unit == "percentile":
        return f"P{round(value)}"
    return "Bank" if value >= 0.5 else "Non-Bank"


def classify_risk_tier(
    distress_prob: float,
    *,
    watch_threshold: float = DEFAULT_RISK_THRESHOLDS["watch"],
    high_risk_threshold: float = DEFAULT_RISK_THRESHOLDS["high_risk"],
) -> Literal["SAFE", "WATCH", "HIGH_RISK"]:
    """Map distress probability ``[0, 1]`` to Arthala ID traffic-light risk tiers."""
    if distress_prob >= high_risk_threshold:
        return "HIGH_RISK"
    if distress_prob >= watch_threshold:
        return "WATCH"
    return "SAFE"


def _impact_magnitude(abs_shap: float) -> Literal["high", "medium", "low"]:
    if abs_shap >= 0.50:
        return "high"
    if abs_shap >= 0.15:
        return "medium"
    return "low"


def _template_for(feature: str) -> BilingualFeatureTemplate:
    if feature in BILINGUAL_FEATURE_TEMPLATES:
        return BILINGUAL_FEATURE_TEMPLATES[feature]
    pretty = feature.replace("_", " ").title()
    return BilingualFeatureTemplate(
        label_en=pretty,
        label_id=pretty,
        unit="ratio",
        risk_increasing_en=f"{pretty} ({{value}}) increased estimated distress risk",
        risk_increasing_id=f"{pretty} ({{value}}) meningkatkan estimasi risiko kesulitan keuangan",
        risk_reducing_en=f"{pretty} ({{value}}) reduced estimated distress risk",
        risk_reducing_id=f"{pretty} ({{value}}) menurunkan estimasi risiko kesulitan keuangan",
        missing_en=f"Missing {pretty} data contributed to model uncertainty",
        missing_id=f"Data {pretty} tidak tersedia sehingga memengaruhi ketidakpastian model",
    )


def build_bilingual_driver_pair(
    feature: str,
    raw_value: Any,
    shap_value: float,
) -> tuple[ShapDriverExplanation, ShapDriverExplanation]:
    """Render synchronized EN and ID ``ShapDriverExplanation`` models for one feature."""
    tpl = _template_for(feature)
    clean_val: float | None
    if raw_value is None or (isinstance(raw_value, float) and not math.isfinite(raw_value)):
        clean_val = None
    else:
        try:
            num = float(raw_value)
            clean_val = num if math.isfinite(num) else None
        except (TypeError, ValueError):
            clean_val = None

    direction: Literal["increases_risk", "reduces_risk"] = (
        "increases_risk" if shap_value >= 0.0 else "reduces_risk"
    )
    magnitude = _impact_magnitude(abs(shap_value))
    rounded_shap = round(float(shap_value), 6)
    fmt_en = format_feature_value(clean_val, tpl.unit, lang="en")
    fmt_id = format_feature_value(clean_val, tpl.unit, lang="id")

    if clean_val is None:
        reason_en = tpl.missing_en
        reason_id = tpl.missing_id
    elif direction == "increases_risk":
        reason_en = tpl.risk_increasing_en.format(value=fmt_en)
        reason_id = tpl.risk_increasing_id.format(value=fmt_id)
    else:
        reason_en = tpl.risk_reducing_en.format(value=fmt_en)
        reason_id = tpl.risk_reducing_id.format(value=fmt_id)

    en_driver = ShapDriverExplanation(
        feature=feature,
        label=tpl.label_en,
        feature_value=round(clean_val, 6) if clean_val is not None else None,
        formatted_value=fmt_en,
        shap_value=rounded_shap,
        direction=direction,
        impact_magnitude=magnitude,
        reason=reason_en,
    )
    id_driver = ShapDriverExplanation(
        feature=feature,
        label=tpl.label_id,
        feature_value=round(clean_val, 6) if clean_val is not None else None,
        formatted_value=fmt_id,
        shap_value=rounded_shap,
        direction=direction,
        impact_magnitude=magnitude,
        reason=reason_id,
    )
    return en_driver, id_driver


def prepare_single_row_frame(
    features: Mapping[str, Any],
    feature_columns: Sequence[str],
) -> pd.DataFrame:
    """Build a numeric 1-row DataFrame strictly ordered by ``feature_columns``."""
    row: dict[str, float] = {}
    for col in feature_columns:
        val = features.get(col)
        if val is None:
            row[col] = float("nan")
        elif isinstance(val, bool):
            row[col] = 1.0 if val else 0.0
        else:
            try:
                num = float(val)
                row[col] = num if math.isfinite(num) else float("nan")
            except (TypeError, ValueError):
                row[col] = float("nan")
    return pd.DataFrame([row], columns=list(feature_columns), dtype="float64")


def _normalize_expected_value(raw_expected: Any) -> float:
    arr = np.asarray(raw_expected, dtype=float).ravel()
    if arr.size == 0:
        return 0.0
    return float(arr[1]) if arr.size >= 2 else float(arr[0])


def _normalize_single_shap_row(raw_shap: Any, n_features: int) -> np.ndarray[Any, Any]:
    if isinstance(raw_shap, list):
        arr = np.asarray(raw_shap[1] if len(raw_shap) >= 2 else raw_shap[0], dtype=float)
    else:
        arr = np.asarray(raw_shap, dtype=float)
        if arr.ndim == 3 and arr.shape[-1] >= 2:
            arr = arr[:, :, 1]
    vec = arr.ravel()
    if vec.size != n_features:
        raise ValueError(f"Expected {n_features} SHAP values, got {vec.size}")
    return vec


class OnlineShapExplainer:
    """Startup-loaded LightGBM + exact ``shap.TreeExplainer`` scorer for FastAPI."""

    def __init__(
        self,
        model: lgb.LGBMClassifier | lgb.Booster,
        *,
        feature_columns: Sequence[str] = MODEL_FEATURE_COLUMNS,
        risk_thresholds: Mapping[str, float] | None = None,
    ) -> None:
        self._model = model
        self._feature_columns = validate_feature_columns(feature_columns)
        thresholds = dict(DEFAULT_RISK_THRESHOLDS)
        if risk_thresholds:
            thresholds.update({str(k): float(v) for k, v in risk_thresholds.items()})
        self._watch_threshold = thresholds["watch"]
        self._high_risk_threshold = thresholds["high_risk"]
        self._explainer = shap.TreeExplainer(model)
        self._base_value = _normalize_expected_value(self._explainer.expected_value)

    @property
    def feature_columns(self) -> tuple[str, ...]:
        """Return ordered leak-free model feature columns."""
        return self._feature_columns

    def _predict_prob(self, x_row: pd.DataFrame) -> float:
        if isinstance(self._model, lgb.Booster):
            raw = float(np.asarray(self._model.predict(x_row), dtype=float).ravel()[0])
            return round(min(max(raw, 0.0), 1.0), 5)
        proba = np.asarray(self._model.predict_proba(x_row), dtype=float)
        if proba.ndim == 2 and proba.shape[1] >= 2:
            classes = list(getattr(self._model, "classes_", [0, 1]))
            pos_idx = classes.index(1) if 1 in classes else 1
            val = float(proba[0, pos_idx])
        else:
            val = float(proba.ravel()[0])
        return round(min(max(val, 0.0), 1.0), 5)

    def predict_and_explain(
        self,
        features: Mapping[str, Any],
        *,
        top_k: int = 3,
    ) -> tuple[
        float,
        Literal["SAFE", "WATCH", "HIGH_RISK"],
        float,
        list[ShapDriverExplanation],
        list[ShapDriverExplanation],
    ]:
        """Return ``(prob, risk_tier, base_value, shap_top3_en, shap_top3_id)`` for 1 request."""
        x_row = prepare_single_row_frame(features, self._feature_columns)
        prob = self._predict_prob(x_row)
        tier = classify_risk_tier(
            prob,
            watch_threshold=self._watch_threshold,
            high_risk_threshold=self._high_risk_threshold,
        )
        shap_vec = _normalize_single_shap_row(
            self._explainer.shap_values(x_row),
            n_features=len(self._feature_columns),
        )

        k = max(1, min(top_k, len(self._feature_columns)))
        ranked = sorted(
            range(len(self._feature_columns)),
            key=lambda i: (-abs(float(shap_vec[i])), self._feature_columns[i]),
        )[:k]

        drivers_en: list[ShapDriverExplanation] = []
        drivers_id: list[ShapDriverExplanation] = []
        row_vals = x_row.iloc[0]
        for idx in ranked:
            feat = self._feature_columns[idx]
            en_drv, id_drv = build_bilingual_driver_pair(
                feat,
                row_vals.iloc[idx],
                float(shap_vec[idx]),
            )
            drivers_en.append(en_drv)
            drivers_id.append(id_drv)

        return prob, tier, round(self._base_value, 6), drivers_en, drivers_id


def heuristic_fallback_explain(
    features: Mapping[str, Any],
    *,
    top_k: int = 3,
) -> tuple[
    float,
    Literal["SAFE", "WATCH", "HIGH_RISK"],
    float,
    list[ShapDriverExplanation],
    list[ShapDriverExplanation],
]:
    """Deterministic ``rule-baseline-v0`` fallback when no S3/local LightGBM bundle is present."""
    is_bank = bool(features.get("is_banking_sector") or False)

    def _f(name: str) -> float | None:
        raw = features.get(name)
        if raw is None:
            return None
        try:
            num = float(raw)
            return num if math.isfinite(num) else None
        except (TypeError, ValueError):
            return None

    altman = _f("altman_z_score")
    beneish = _f("beneish_m_score")
    accruals = _f("accruals_ratio")
    st_debt = _f("short_term_debt_pressure")
    roe = _f("roe_pct")
    der = _f("der")

    contrib: dict[str, float] = {}
    if altman is not None:
        contrib["altman_z_score"] = 0.65 if altman < 1.81 else (0.25 if altman < 2.60 else -0.45)
    if beneish is not None:
        contrib["beneish_m_score"] = 0.45 if beneish > -1.78 else -0.22
    if accruals is not None:
        contrib["accruals_ratio"] = 0.42 if accruals > 0.10 else -0.20
    if st_debt is not None:
        contrib["short_term_debt_pressure"] = (
            0.50 if st_debt >= 2.0 else (0.20 if st_debt >= 1.0 else -0.18)
        )
    if roe is not None:
        contrib["roe_pct"] = 0.35 if roe < 0.0 else (-0.25 if roe >= 12.0 else 0.05)
    if der is not None and not is_bank:
        contrib["der"] = 0.40 if (der < 0.0 or der > 3.0) else -0.15
    elif is_bank:
        contrib["is_banking_sector"] = -0.18

    if not contrib:
        contrib = {"altman_z_score": 0.0, "accruals_ratio": 0.0, "roe_pct": 0.0}

    base_logit = -1.65
    logit = base_logit + sum(contrib.values())
    prob = round(1.0 / (1.0 + math.exp(-max(min(logit, 15.0), -15.0))), 5)
    tier = classify_risk_tier(prob)

    ranked = sorted(contrib.items(), key=lambda item: (-abs(item[1]), item[0]))[: max(1, top_k)]
    drivers_en: list[ShapDriverExplanation] = []
    drivers_id: list[ShapDriverExplanation] = []
    for feat, score in ranked:
        en_drv, id_drv = build_bilingual_driver_pair(feat, features.get(feat), score)
        drivers_en.append(en_drv)
        drivers_id.append(id_drv)

    return prob, tier, base_logit, drivers_en, drivers_id
