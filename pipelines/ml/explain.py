"""Bilingual SHAP TreeExplainer engine for IDX financial distress scoring (Task 2.3).

Implements Section 6.2 of ``docs/Implementation_Plan.md`` and ``AGENTS.md`` §5.3:
- Computes exact ``shap.TreeExplainer`` feature attributions for LightGBM distress models.
- Normalizes SHAP outputs across 2D / 3D / list binary layouts and extracts the Top-3
  contributing features per prediction (ranked by ``|shap_value|``).
- Maps every driver into structured, Pydantic-v2-validated English (``shap_top3_en``)
  and Bahasa Indonesia (``shap_top3_id``) explanation payloads suitable for both Neon
  Postgres ``JSONB`` storage (``mart_screener_latest``) and FastAPI ``POST /v1/predict/distress``.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

import lightgbm as lgb
import numpy as np
import pandas as pd
import shap
import structlog
from pydantic import BaseModel, Field

from pipelines.ml.labels import MODEL_FEATURE_COLUMNS
from pipelines.ml.train import (
    DEFAULT_RISK_THRESHOLDS,
    prepare_feature_matrix,
    validate_no_target_leakage_columns,
)

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

FormatUnit = Literal["ratio", "pct", "multiple", "score", "idr", "years", "bool", "percentile"]


@dataclass(frozen=True, slots=True)
class BilingualFeatureTemplate:
    """Bilingual (EN/ID) human-readable templates for a single distress model feature."""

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
    """Single structured SHAP attribution driver serialized into EN/ID JSONB arrays."""

    feature: str
    label: str
    feature_value: float | None = None
    formatted_value: str
    shap_value: float
    direction: Literal["increases_risk", "reduces_risk"]
    impact_magnitude: Literal["high", "medium", "low"]
    reason: str


class DistressExplanation(BaseModel):
    """Full scored distress prediction with bilingual Top-3 SHAP explanations."""

    ticker: str | None = None
    distress_prob: float = Field(ge=0.0, le=1.0)
    risk_tier: Literal["SAFE", "WATCH", "HIGH_RISK"]
    base_value: float
    shap_top3_en: list[ShapDriverExplanation]
    shap_top3_id: list[ShapDriverExplanation]

    def to_json_pair(self) -> tuple[str, str]:
        """Serialize ``(shap_top3_en, shap_top3_id)`` into compact JSON strings for JSONB."""
        en_json = json.dumps([d.model_dump() for d in self.shap_top3_en], ensure_ascii=False)
        id_json = json.dumps([d.model_dump() for d in self.shap_top3_id], ensure_ascii=False)
        return en_json, id_json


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


def _classify_magnitude(shap_val: float) -> Literal["high", "medium", "low"]:
    abs_val = abs(shap_val)
    if abs_val >= 0.50:
        return "high"
    if abs_val >= 0.15:
        return "medium"
    return "low"


def _normalize_binary_shap_values(
    raw_shap: Any,
    *,
    n_samples: int,
    n_features: int,
) -> np.ndarray[Any, Any]:
    """Normalize 2D, 3D, or 2-class list SHAP outputs into shape ``(n_samples, n_features)``."""
    if isinstance(raw_shap, list):
        arr = np.asarray(raw_shap[1] if len(raw_shap) >= 2 else raw_shap[0], dtype=float)
    else:
        arr = np.asarray(raw_shap, dtype=float)

    if arr.ndim == 3:
        arr = arr[:, :, 1] if arr.shape[2] >= 2 else arr[:, :, 0]
    if arr.ndim == 1 and n_samples == 1:
        arr = arr.reshape(1, -1)
    if arr.shape != (n_samples, n_features):
        raise ValueError(
            f"Unexpected SHAP matrix shape {arr.shape}; expected ({n_samples}, {n_features})"
        )
    return arr


def _normalize_expected_value(raw_expected: Any) -> float:
    """Extract scalar positive-class log-odds base value from ``TreeExplainer.expected_value``."""
    if isinstance(raw_expected, (list, tuple)):
        return float(raw_expected[1] if len(raw_expected) >= 2 else raw_expected[0])
    arr = np.asarray(raw_expected, dtype=float).ravel()
    if arr.size >= 2:
        return float(arr[1])
    if arr.size == 1:
        return float(arr[0])
    return 0.0


def _build_driver_pair(
    feature: str,
    raw_value: Any,
    shap_val: float,
) -> tuple[ShapDriverExplanation, ShapDriverExplanation]:
    """Map one ``(feature, value, shap_value)`` observation to EN and ID driver schemas."""
    clean_val: float | None = None
    if raw_value is not None:
        try:
            f_val = float(raw_value)
            if math.isfinite(f_val):
                clean_val = round(f_val, 6)
        except (TypeError, ValueError):
            clean_val = None

    direction: Literal["increases_risk", "reduces_risk"] = (
        "increases_risk" if shap_val > 0.0 else "reduces_risk"
    )
    magnitude = _classify_magnitude(shap_val)
    rounded_shap = round(float(shap_val), 6)

    tpl = BILINGUAL_FEATURE_TEMPLATES.get(feature)
    if tpl is not None:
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
        label_en = tpl.label_en
        label_id = tpl.label_id
    else:
        fmt_en = format_feature_value(clean_val, "score", lang="en")
        fmt_id = fmt_en
        label_en = feature.replace("_", " ").title()
        label_id = label_en
        if direction == "increases_risk":
            reason_en = f"{label_en} ({fmt_en}) increased financial distress risk"
            reason_id = f"{label_id} ({fmt_id}) meningkatkan risiko kesulitan keuangan"
        else:
            reason_en = f"{label_en} ({fmt_en}) reduced financial distress risk"
            reason_id = f"{label_id} ({fmt_id}) menurunkan risiko kesulitan keuangan"

    en_driver = ShapDriverExplanation(
        feature=feature,
        label=label_en,
        feature_value=clean_val,
        formatted_value=fmt_en,
        shap_value=rounded_shap,
        direction=direction,
        impact_magnitude=magnitude,
        reason=reason_en,
    )
    id_driver = ShapDriverExplanation(
        feature=feature,
        label=label_id,
        feature_value=clean_val,
        formatted_value=fmt_id,
        shap_value=rounded_shap,
        direction=direction,
        impact_magnitude=magnitude,
        reason=reason_id,
    )
    return en_driver, id_driver


class BilingualShapExplainer:
    """Computes LightGBM ``TreeExplainer`` values and renders bilingual EN/ID Top-3 reasons."""

    def __init__(
        self,
        model: lgb.LGBMClassifier | lgb.Booster,
        *,
        feature_columns: Sequence[str] = MODEL_FEATURE_COLUMNS,
        risk_thresholds: Mapping[str, float] | None = None,
    ) -> None:
        self._model = model
        self._feature_columns = validate_no_target_leakage_columns(feature_columns)
        thresholds = dict(DEFAULT_RISK_THRESHOLDS)
        if risk_thresholds:
            thresholds.update({str(k): float(v) for k, v in risk_thresholds.items()})
        self._watch_threshold = thresholds["watch"]
        self._high_risk_threshold = thresholds["high_risk"]
        self._explainer = shap.TreeExplainer(model)
        self._base_value = _normalize_expected_value(self._explainer.expected_value)

    @property
    def feature_columns(self) -> tuple[str, ...]:
        """Return ordered leak-free feature columns expected by the explainer."""
        return self._feature_columns

    @property
    def base_value(self) -> float:
        """Return positive-class expected value (log-odds baseline) from ``TreeExplainer``."""
        return self._base_value

    def _predict_probs(self, x_matrix: pd.DataFrame) -> np.ndarray[Any, Any]:
        if isinstance(self._model, lgb.Booster):
            raw = np.asarray(self._model.predict(x_matrix), dtype=float).ravel()
            return np.asarray(np.clip(raw, 0.0, 1.0), dtype=float)
        proba = np.asarray(self._model.predict_proba(x_matrix), dtype=float)
        if proba.ndim == 2 and proba.shape[1] >= 2:
            classes = list(getattr(self._model, "classes_", [0, 1]))
            pos_idx = classes.index(1) if 1 in classes else 1
            return np.asarray(np.clip(proba[:, pos_idx], 0.0, 1.0), dtype=float)
        return np.asarray(np.clip(proba.ravel(), 0.0, 1.0), dtype=float)

    def compute_shap_matrix(self, df: pd.DataFrame) -> tuple[pd.DataFrame, np.ndarray[Any, Any]]:
        """Return sanitized feature matrix ``X`` and exact TreeSHAP matrix ``(n_rows, n_feats)``."""
        x_matrix = prepare_feature_matrix(df, self._feature_columns)
        raw_shap = self._explainer.shap_values(x_matrix)
        shap_matrix = _normalize_binary_shap_values(
            raw_shap,
            n_samples=len(x_matrix),
            n_features=len(self._feature_columns),
        )
        return x_matrix, shap_matrix

    def explain_dataframe(
        self,
        df: pd.DataFrame,
        *,
        top_k: int = 3,
    ) -> list[DistressExplanation]:
        """Compute probabilities and bilingual Top-K SHAP explanations for every row in ``df``."""
        if top_k < 1:
            raise ValueError(f"top_k must be >= 1, got {top_k}")
        if df.empty:
            return []

        x_matrix, shap_matrix = self.compute_shap_matrix(df)
        probs = self._predict_probs(x_matrix)
        tickers: list[str | None] = (
            [str(t) if pd.notna(t) else None for t in df["ticker"].tolist()]
            if "ticker" in df.columns
            else [None] * len(df)
        )

        explanations: list[DistressExplanation] = []
        k = min(top_k, len(self._feature_columns))
        for row_idx in range(len(x_matrix)):
            row_vals = x_matrix.iloc[row_idx]
            row_shap = shap_matrix[row_idx]
            ranked = sorted(
                range(len(self._feature_columns)),
                key=lambda i: (-abs(float(row_shap[i])), self._feature_columns[i]),
            )[:k]

            drivers_en: list[ShapDriverExplanation] = []
            drivers_id: list[ShapDriverExplanation] = []
            for feat_idx in ranked:
                feat_name = self._feature_columns[feat_idx]
                en_drv, id_drv = _build_driver_pair(
                    feat_name,
                    row_vals.iloc[feat_idx],
                    float(row_shap[feat_idx]),
                )
                drivers_en.append(en_drv)
                drivers_id.append(id_drv)

            prob = round(float(probs[row_idx]), 5)
            tier = classify_risk_tier(
                prob,
                watch_threshold=self._watch_threshold,
                high_risk_threshold=self._high_risk_threshold,
            )
            explanations.append(
                DistressExplanation(
                    ticker=tickers[row_idx],
                    distress_prob=prob,
                    risk_tier=tier,
                    base_value=round(self._base_value, 6),
                    shap_top3_en=drivers_en,
                    shap_top3_id=drivers_id,
                )
            )

        logger.info(
            "ml_explain.batch_explained",
            rows_explained=len(explanations),
            top_k=k,
        )
        return explanations

    def explain_single(
        self,
        features: Mapping[Any, Any],
        *,
        ticker: str | None = None,
        top_k: int = 3,
    ) -> DistressExplanation:
        """Score and explain one feature dict (for FastAPI ``POST /v1/predict/distress``)."""
        row: dict[str, Any] = {str(k): v for k, v in features.items()}
        if ticker is not None:
            row["ticker"] = ticker
        frame = pd.DataFrame([row])
        return self.explain_dataframe(frame, top_k=top_k)[0]

    def annotate_predictions_dataframe(
        self,
        df: pd.DataFrame,
        *,
        top_k: int = 3,
    ) -> pd.DataFrame:
        """Return copy of ``df`` annotated with ``distress_prob``, ``risk_tier``, and EN/ID JSON."""
        out = df.copy()
        explanations = self.explain_dataframe(df, top_k=top_k)
        json_pairs = [exp.to_json_pair() for exp in explanations]
        out["distress_prob"] = [exp.distress_prob for exp in explanations]
        out["risk_tier"] = [exp.risk_tier for exp in explanations]
        out["shap_top3_en"] = [pair[0] for pair in json_pairs]
        out["shap_top3_id"] = [pair[1] for pair in json_pairs]
        out["shap_base_value"] = [exp.base_value for exp in explanations]
        return out
