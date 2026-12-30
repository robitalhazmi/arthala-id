"""v1.5 Dividend Sustainability Predictor (>25% dividend cut LightGBM + SHAP pipeline).

Implements Task 6.1 (``docs/Task.md``) and ``docs/Implementation_Plan.md`` §6.3:
- Consumes the Gold ``feat_dividend_safety`` feature store (combining v1 Gold forensic &
  fundamental features with leak-free multi-year IDX payout history).
- Builds causal ground-truth labels (``label_dividend_cut = 1`` when next fiscal year DPS
  drops by ``> 25%`` or is suspended) strictly for mature fiscal years so no future payout
  information leaks into training or inference.
- Trains a regularized ``lightgbm.LGBMClassifier`` using strict chronological expanding-window
  CV and out-of-time holdout evaluation, logs metrics & artifacts to MLflow, gates promotion
  ``@staging -> @production`` on PR-AUC, and batch-scores ``fct_dividend_calendar`` in Neon
  Postgres (zero additional memory footprint on the 1 vCPU / 2 GB Coolify VPS).
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import math
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal, Protocol

import boto3
import duckdb
import joblib
import lightgbm as lgb
import mlflow
import mlflow.lightgbm
import numpy as np
import pandas as pd
import psycopg
import shap
import sklearn
import structlog
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
from dotenv import dotenv_values
from mlflow.exceptions import MlflowException
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient
from prometheus_client import Counter
from pydantic import BaseModel, Field

from pipelines.ingestion.contracts import R2StorageSettings
from pipelines.ingestion.market_collector import normalize_idx_ticker
from pipelines.ingestion.runner import PipelineRunStoreProtocol, PostgresPipelineRunStore
from pipelines.ingestion.sync_neon import assert_local_postgres_url
from pipelines.ml.explain import ShapDriverExplanation
from pipelines.ml.labels import assert_local_r2_endpoint, resolve_duckdb_path
from pipelines.ml.promote import (
    PRODUCTION_ALIAS,
    STAGING_ALIAS,
    PromotionDecision,
    PromotionPolicy,
    build_production_bundle_keys,
    promote_staging_to_production,
)
from pipelines.ml.score import (
    BatchScoringSettings,
    LoadedProductionModel,
    ProductionModelNotFoundError,
    S3ObjectClientProtocol,
    _clamp_model_version,
)
from pipelines.ml.train import (
    FORBIDDEN_FEATURE_COLUMNS,
    EvaluationMetrics,
    FoldEvaluationResult,
    LightGBMHyperparams,
    TrainingSettings,
    _ensure_sqlite_parent_dir,
    _supports_model_registry,
    compute_classification_metrics,
    compute_scale_pos_weight,
    configure_mlflow_s3_env,
    prepare_feature_matrix,
    upload_inference_bundle_s3,
)

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

DividendSafetyTier = Literal["SAFE", "WATCH", "AT_RISK"]

DIVIDEND_CUT_THRESHOLD = 0.25
DEFAULT_DIVIDEND_EXPERIMENT_NAME = "arthala-dividend-v15"
DEFAULT_DIVIDEND_MODEL_NAME = "arthala-dividend-lgbm"
PIPELINE_NAME_DIVIDEND_SAFETY_SCORE = "ml_dividend_safety_score"
MIN_MATURE_ROWS_REAL_ONLY = 16

DEFAULT_DIVIDEND_SAFETY_THRESHOLDS: dict[str, float] = {
    "watch": 0.25,
    "at_risk": 0.55,
}

DIVIDEND_FEATURE_COLUMNS: tuple[str, ...] = (
    "is_banking_sector",
    "annual_dps",
    "dps_growth_yoy_pct",
    "dps_3y_trend_ratio",
    "payout_ratio_pct",
    "cash_payout_coverage",
    "dividend_streak_years",
    "prior_cut_count_3y",
    "dividend_yield_pct",
    "roe_pct",
    "der",
    "leverage_assets_ratio",
    "equity_to_assets_ratio",
    "rev_growth_yoy_pct",
    "net_inc_growth_yoy_pct",
    "accruals_ratio",
    "altman_z_score",
    "beneish_m_score",
    "short_term_debt_pressure",
    "altman_z_sector_pct",
    "roe_sector_pct",
)

DIVIDEND_FORBIDDEN_FEATURE_COLUMNS: frozenset[str] = frozenset(
    {
        *FORBIDDEN_FEATURE_COLUMNS,
        "label_dividend_cut",
        "next_fy_annual_dps",
        "next_fy_dps_change_pct",
        "label_reason",
    }
)

VALID_DIVIDEND_SAFETY_TIERS: frozenset[str] = frozenset({"SAFE", "WATCH", "AT_RISK"})

ML_DIVIDEND_SCORE_ROWS_TOTAL = Counter(
    "ml_dividend_score_rows_total",
    "Total IDX issuer rows scored by the v1.5 LightGBM dividend sustainability model",
    labelnames=("safety_tier",),
)

SQL_ENSURE_DIVIDEND_CUT_PROB_COL = (
    "ALTER TABLE fct_dividend_calendar ADD COLUMN IF NOT EXISTS dividend_cut_prob NUMERIC(6, 5);"
)

SQL_UPDATE_DIVIDEND_SAFETY = """
UPDATE fct_dividend_calendar
SET
    dividend_safety_tier = %s,
    dividend_cut_prob = %s
WHERE ticker = %s;
"""


@dataclass(frozen=True, slots=True)
class DividendBilingualTemplate:
    """Human-readable English & Bahasa Indonesia templates for dividend cut SHAP drivers."""

    label_en: str
    label_id: str
    risk_en: str
    risk_id: str
    safe_en: str
    safe_id: str
    unit: Literal["pct", "ratio", "idr", "count", "score", "bool"] = "ratio"


DIVIDEND_BILINGUAL_TEMPLATES: dict[str, DividendBilingualTemplate] = {
    "payout_ratio_pct": DividendBilingualTemplate(
        label_en="Dividend Payout Ratio",
        label_id="Rasio Pembayaran Dividen (DPR)",
        risk_en="Stretched payout ratio ({value}) leaves thin earnings cushion against a >25% cut",
        risk_id=(
            "Rasio payout tinggi ({value}) menyisakan bantalan laba tipis terhadap pemangkasan >25%"
        ),
        safe_en="Conservative payout ratio ({value}) supports durable cash distributions",
        safe_id="Rasio payout konservatif ({value}) menopang keberlanjutan dividen tunai",
        unit="pct",
    ),
    "cash_payout_coverage": DividendBilingualTemplate(
        label_en="Cash / Earnings Payout Coverage",
        label_id="Cakupan Kas / Laba terhadap Dividen",
        risk_en="Thin cash/earnings dividend coverage ({value}) signals payout strain",
        risk_id="Cakupan kas/laba terhadap dividen tipis ({value}) menandakan tekanan pembayaran",
        safe_en="Strong cash/earnings dividend coverage ({value}) backs payout sustainability",
        safe_id="Cakupan kas/laba kuat ({value}) memperkuat ketahanan dividen",
        unit="ratio",
    ),
    "dps_growth_yoy_pct": DividendBilingualTemplate(
        label_en="YoY DPS Growth",
        label_id="Pertumbuhan DPS Tahunan (YoY)",
        risk_en="Weak or volatile recent DPS trend ({value}) increases next-year cut risk",
        risk_id=(
            "Tren pertumbuhan DPS lemah atau berfluktuasi ({value}) menaikkan risiko pemangkasan"
        ),
        safe_en="Steady YoY DPS progression ({value}) reflects disciplined capital return",
        safe_id="Pertumbuhan DPS stabil ({value}) mencerminkan kebijakan dividen yang disiplin",
        unit="pct",
    ),
    "dps_3y_trend_ratio": DividendBilingualTemplate(
        label_en="3-Year DPS Trend Ratio",
        label_id="Rasio Tren DPS 3 Tahun",
        risk_en=(
            "Current payout diverges from 3-year DPS baseline ({value}), raising normalization risk"
        ),
        risk_id="Dividen saat ini menyimpang dari rata-rata 3 tahun ({value}), rawan normalisasi",
        safe_en="Payout tracks 3-year DPS history smoothly ({value})",
        safe_id="Pembayaran selaras dengan rata-rata DPS 3 tahun ({value})",
        unit="ratio",
    ),
    "prior_cut_count_3y": DividendBilingualTemplate(
        label_en="Prior >25% Cuts (3Y)",
        label_id="Riwayat Pangkas >25% (3 Thn)",
        risk_en="Recent history of >25% dividend cuts ({value}) signals variable payout policy",
        risk_id="Riwayat pemangkasan dividen >25% ({value}) menandakan kebijakan payout fluktuatif",
        safe_en="Clean 3-year record without major dividend cuts ({value})",
        safe_id="Rekam jejak 3 tahun bersih tanpa pemangkasan dividen besar ({value})",
        unit="count",
    ),
    "dividend_streak_years": DividendBilingualTemplate(
        label_en="Consecutive Dividend Streak",
        label_id="Rekor Dividen Berturut-turut",
        risk_en="Short uninterrupted dividend streak ({value}) lowers payout predictability",
        risk_id=(
            "Rekor dividen berturut-turut masih singkat ({value}), prediktabilitas lebih rendah"
        ),
        safe_en="Consistent multi-year dividend streak ({value}) supports continuity",
        safe_id="Rekor dividen konsisten ({value}) mendukung kesinambungan pembayaran",
        unit="count",
    ),
    "roe_pct": DividendBilingualTemplate(
        label_en="Return on Equity (ROE)",
        label_id="Imbal Hasil Ekuitas (ROE)",
        risk_en="Compressed ROE ({value}) pressures distributable earnings",
        risk_id="ROE tertekan ({value}) mempersempit kapasitas laba yang dapat dibagikan",
        safe_en="Healthy ROE ({value}) sustains internally funded dividends",
        safe_id="ROE sehat ({value}) menopang dividen dari laba internal",
        unit="pct",
    ),
    "net_inc_growth_yoy_pct": DividendBilingualTemplate(
        label_en="YoY Net Income Growth",
        label_id="Pertumbuhan Laba Bersih (YoY)",
        risk_en="Contracting net income ({value}) threatens next-year DPS capacity",
        risk_id="Kontraksi laba bersih ({value}) mengancam kapasitas DPS tahun depan",
        safe_en="Positive net income momentum ({value}) strengthens dividend capacity",
        safe_id="Momentum laba bersih positif ({value}) memperkuat kapasitas dividen",
        unit="pct",
    ),
    "short_term_debt_pressure": DividendBilingualTemplate(
        label_en="Short-Term Debt Pressure",
        label_id="Tekanan Utang Jangka Pendek",
        risk_en="Elevated short-term debt burden ({value}) competes with cash dividends",
        risk_id="Beban utang jangka pendek tinggi ({value}) bersaing dengan kas untuk dividen",
        safe_en="Manageable short-term debt load ({value}) preserves cash for shareholders",
        safe_id="Beban utang jangka pendek terkendali ({value}) menjaga ruang kas dividen",
        unit="ratio",
    ),
    "altman_z_score": DividendBilingualTemplate(
        label_en="Altman Z-Score",
        label_id="Skor Altman Z",
        risk_en="Lower balance-sheet solvency score ({value}) increases cash retention pressure",
        risk_id=(
            "Skor solvabilitas neraca rendah ({value}) mendorong penahanan kas dibanding dividen"
        ),
        safe_en="Solid balance-sheet solvency ({value}) underpins dividend resilience",
        safe_id="Solvabilitas neraca solid ({value}) menopang ketahanan dividen",
        unit="score",
    ),
    "accruals_ratio": DividendBilingualTemplate(
        label_en="Cash-Flow Accruals Ratio",
        label_id="Rasio Akrual Arus Kas",
        risk_en=("High accruals ({value}) indicate accounting profit outpacing cash for dividends"),
        risk_id=(
            "Akrual tinggi ({value}) menandakan laba akuntansi melebihi kas nyata untuk dividen"
        ),
        safe_en="Cash-backed earnings quality ({value}) supports reliable cash payouts",
        safe_id="Kualitas laba didukung arus kas ({value}) memperkuat keandalan dividen tunai",
        unit="score",
    ),
    "dividend_yield_pct": DividendBilingualTemplate(
        label_en="Dividend Yield",
        label_id="Imbal Hasil Dividen (Yield)",
        risk_en=(
            "Abnormally elevated yield ({value}) can reflect market skepticism over durability"
        ),
        risk_id=("Yield sangat tinggi ({value}) dapat mencerminkan keraguan pasar atas daya tahan"),
        safe_en="Balanced dividend yield ({value}) aligns with earnings fundamentals",
        safe_id="Yield dividen seimbang ({value}) selaras dengan fundamental laba",
        unit="pct",
    ),
}


class DividendSafetySettings(BatchScoringSettings):
    """Settings for v1.5 dividend sustainability training, promotion, and batch scoring."""

    mlflow_dividend_experiment_name: str = Field(
        default=DEFAULT_DIVIDEND_EXPERIMENT_NAME,
        alias="MLFLOW_DIVIDEND_EXPERIMENT_NAME",
    )
    mlflow_dividend_model_name: str = Field(
        default=DEFAULT_DIVIDEND_MODEL_NAME,
        alias="MLFLOW_DIVIDEND_MODEL_NAME",
    )

    def to_dividend_training_settings(self) -> TrainingSettings:
        """Return ``TrainingSettings`` configured for the v1.5 dividend model registry."""
        return TrainingSettings(
            APP_ENV=self.app_env,
            DBT_DUCKDB_PATH=self.dbt_duckdb_path,
            MLFLOW_TRACKING_URI=self.mlflow_tracking_uri,
            MLFLOW_ARTIFACT_ROOT=self.mlflow_artifact_root,
            MLFLOW_S3_ENDPOINT_URL=self.mlflow_s3_endpoint_url,
            MLFLOW_EXPERIMENT_NAME=self.mlflow_dividend_experiment_name,
            MLFLOW_MODEL_NAME=self.mlflow_dividend_model_name,
            R2_ENDPOINT_URL=self.r2_endpoint_url,
            R2_ACCESS_KEY_ID=self.r2_access_key_id,
            R2_SECRET_ACCESS_KEY=self.r2_secret_access_key,
            R2_BUCKET=self.r2_bucket,
            R2_REGION=self.r2_region,
        )


class DividendDatasetSummary(BaseModel):
    """Audit summary of causal dividend-cut labels and chronological splits."""

    total_rows: int
    mature_rows: int
    positive_cuts: int
    negative_sustained: int
    positive_rate: float
    min_fiscal_year: int
    max_fiscal_year: int
    max_mature_fiscal_year: int
    cut_threshold: float = DIVIDEND_CUT_THRESHOLD
    dataset_mode: Literal["real_only", "real_plus_prior", "fixtures"]
    dataset_sha256: str


@dataclass(slots=True)
class DividendTrainingResult:
    """In-memory trained LightGBM dividend-cut classifier and chronological metrics."""

    model: lgb.LGBMClassifier
    feature_columns: tuple[str, ...]
    hyperparams: LightGBMHyperparams
    dataset_summary: DividendDatasetSummary
    cv_folds: list[FoldEvaluationResult]
    cv_pr_auc_mean: float
    cv_roc_auc_mean: float | None
    cv_brier_mean: float
    holdout_metrics: EvaluationMetrics
    holdout_train_max_year: int
    holdout_test_min_year: int
    feature_importances: dict[str, float]


@dataclass(frozen=True, slots=True)
class DividendLoggedRunResult:
    """Identifiers and artifact URIs produced after logging a v1.5 dividend MLflow run."""

    run_id: str
    experiment_id: str
    model_uri: str
    registered_model_name: str | None
    registered_model_version: str | None
    bundle_s3_uri: str | None


def _predict_cut_proba(
    model: lgb.LGBMClassifier | lgb.Booster,
    x_eval: pd.DataFrame,
) -> np.ndarray[Any, Any]:
    """Return probability of ``>25%`` dividend cut for ``LGBMClassifier`` or ``lgb.Booster``."""
    if isinstance(model, lgb.Booster):
        raw = np.asarray(model.predict(x_eval), dtype=float).reshape(-1)
        return np.asarray(np.clip(raw, 0.0, 1.0), dtype=float)
    proba = np.asarray(model.predict_proba(x_eval), dtype=float)
    if proba.ndim == 2 and proba.shape[1] >= 2:
        classes = list(getattr(model, "classes_", [0, 1]))
        pos_idx = classes.index(1) if 1 in classes else 1
        return np.asarray(np.clip(proba[:, pos_idx], 0.0, 1.0), dtype=float)
    classes = list(getattr(model, "classes_", [0]))
    return (
        np.ones(len(x_eval), dtype=float) if classes == [1] else np.zeros(len(x_eval), dtype=float)
    )


class DividendBatchScoreSummary(BaseModel):
    """Structured audit summary returned by ``BatchDividendSafetyScorer.run``."""

    run_id: str
    status: Literal["SUCCESS", "SKIPPED", "FAILED"]
    model_version: str | None = None
    model_source: str | None = None
    tickers_scored: int = 0
    calendar_rows_updated: int = 0
    tier_counts: dict[str, int] = Field(
        default_factory=lambda: {"SAFE": 0, "WATCH": 0, "AT_RISK": 0}
    )
    watermark_value: str | None = None
    predictions_s3_uri: str | None = None


class DividendFeatureReaderProtocol(Protocol):
    """Protocol for reading Gold ``feat_dividend_safety`` features."""

    def load_features(self) -> pd.DataFrame: ...


class DividendScoreWriterProtocol(Protocol):
    """Protocol for updating dividend safety columns on ``fct_dividend_calendar``."""

    def update_dividend_safety_scores(self, rows: Sequence[tuple[Any, ...]]) -> int: ...


def validate_no_dividend_leakage_columns(feature_columns: Sequence[str]) -> tuple[str, ...]:
    """Fail fast if any target or future-payout column enters the dividend feature matrix."""
    cols = tuple(feature_columns)
    leaked = sorted(set(cols).intersection(DIVIDEND_FORBIDDEN_FEATURE_COLUMNS))
    if leaked:
        raise ValueError(
            f"Target/future leakage detected in dividend model feature columns: {', '.join(leaked)}"
        )
    if not cols:
        raise ValueError("Dividend model feature_columns must not be empty")
    return cols


def classify_dividend_safety_tier(
    cut_prob: float,
    *,
    thresholds: Mapping[str, float] | None = None,
) -> DividendSafetyTier:
    """Map >25% dividend cut probability ``[0, 1]`` into ``SAFE`` / ``WATCH`` / ``AT_RISK``."""
    cfg = thresholds or DEFAULT_DIVIDEND_SAFETY_THRESHOLDS
    at_risk_cut = float(cfg.get("at_risk", DEFAULT_DIVIDEND_SAFETY_THRESHOLDS["at_risk"]))
    watch_cut = float(cfg.get("watch", DEFAULT_DIVIDEND_SAFETY_THRESHOLDS["watch"]))
    if cut_prob >= at_risk_cut:
        return "AT_RISK"
    if cut_prob >= watch_cut:
        return "WATCH"
    return "SAFE"


def _format_dividend_value(
    value: float | None,
    unit: Literal["pct", "ratio", "idr", "count", "score", "bool"],
) -> str:
    if value is None or (isinstance(value, float) and not math.isfinite(value)):
        return "N/A"
    if unit == "pct":
        return f"{value:.1f}%"
    if unit == "ratio":
        return f"{value:.2f}x"
    if unit == "idr":
        return f"Rp{value:,.0f}"
    if unit == "count":
        return f"{round(value)}"
    if unit == "bool":
        return "Yes" if value >= 0.5 else "No"
    return f"{value:.2f}"


def explain_dividend_prediction(
    model: lgb.LGBMClassifier | lgb.Booster,
    row_features: pd.DataFrame,
    *,
    feature_columns: Sequence[str] = DIVIDEND_FEATURE_COLUMNS,
    top_k: int = 3,
) -> tuple[list[ShapDriverExplanation], list[ShapDriverExplanation]]:
    """Compute synchronized bilingual (EN/ID) Top-K SHAP drivers for dividend cut risk."""
    cols = validate_no_dividend_leakage_columns(feature_columns)
    x_row = prepare_feature_matrix(row_features.iloc[[0]], cols)
    explainer = shap.TreeExplainer(model)
    raw_shap = explainer.shap_values(x_row)
    if isinstance(raw_shap, list):
        arr = np.asarray(raw_shap[-1], dtype=float)
    else:
        arr = np.asarray(raw_shap, dtype=float)
    if arr.ndim == 3:
        shap_vec = arr[0, :, -1]
    elif arr.ndim == 2:
        shap_vec = arr[0]
    else:
        shap_vec = arr.reshape(-1)

    ranked_indices = sorted(
        range(len(cols)),
        key=lambda idx: abs(float(shap_vec[idx])),
        reverse=True,
    )[:top_k]

    en_drivers: list[ShapDriverExplanation] = []
    id_drivers: list[ShapDriverExplanation] = []
    for idx in ranked_indices:
        feat = cols[idx]
        s_val = float(shap_vec[idx])
        raw_val: Any = x_row.iloc[0, idx]
        f_val: float | None = None
        if pd.notna(raw_val):
            cand = float(raw_val)
            if math.isfinite(cand):
                f_val = cand
        direction: Literal["increases_risk", "reduces_risk"] = (
            "increases_risk" if s_val >= 0.0 else "reduces_risk"
        )
        abs_s = abs(s_val)
        magnitude: Literal["high", "medium", "low"] = (
            "high" if abs_s >= 0.35 else ("medium" if abs_s >= 0.12 else "low")
        )
        tpl = DIVIDEND_BILINGUAL_TEMPLATES.get(feat)
        if tpl is not None:
            fmt = _format_dividend_value(f_val, tpl.unit)
            reason_en = (
                tpl.risk_en.format(value=fmt)
                if direction == "increases_risk"
                else tpl.safe_en.format(value=fmt)
            )
            reason_id = (
                tpl.risk_id.format(value=fmt)
                if direction == "increases_risk"
                else tpl.safe_id.format(value=fmt)
            )
            label_en = tpl.label_en
            label_id = tpl.label_id
        else:
            fmt = _format_dividend_value(f_val, "score")
            label_en = feat.replace("_", " ").title()
            label_id = label_en
            reason_en = (
                f"{label_en} ({fmt}) increases dividend cut risk"
                if direction == "increases_risk"
                else f"{label_en} ({fmt}) supports dividend stability"
            )
            reason_id = (
                f"{label_id} ({fmt}) meningkatkan risiko pemangkasan dividen"
                if direction == "increases_risk"
                else f"{label_id} ({fmt}) mendukung kestabilan dividen"
            )

        en_drivers.append(
            ShapDriverExplanation(
                feature=feat,
                label=label_en,
                feature_value=round(f_val, 6) if f_val is not None else None,
                formatted_value=fmt,
                shap_value=round(s_val, 6),
                direction=direction,
                impact_magnitude=magnitude,
                reason=reason_en,
            )
        )
        id_drivers.append(
            ShapDriverExplanation(
                feature=feat,
                label=label_id,
                feature_value=round(f_val, 6) if f_val is not None else None,
                formatted_value=fmt,
                shap_value=round(s_val, 6),
                direction=direction,
                impact_magnitude=magnitude,
                reason=reason_id,
            )
        )
    return en_drivers, id_drivers


def compute_dividend_dataset_watermark(df: pd.DataFrame) -> str:
    """Compute a deterministic SHA-256 watermark over sorted dividend feature keys & labels."""
    if df.empty:
        return hashlib.sha256(b"empty-dividend-dataset").hexdigest()
    ordered = df.sort_values(["ticker", "fiscal_year"]).reset_index(drop=True)
    parts: list[str] = []
    for row in ordered.itertuples(index=False):
        tkr = getattr(row, "ticker", "")
        fy = getattr(row, "fiscal_year", 0)
        dps = getattr(row, "annual_dps", 0.0)
        lbl = getattr(row, "label_dividend_cut", None)
        parts.append(f"{tkr}|{fy}|{dps:.4f}|{lbl}")
    return hashlib.sha256("\n".join(parts).encode("utf-8")).hexdigest()


def _resolve_panel_as_of_timestamp(df: pd.DataFrame) -> pd.Timestamp | None:
    """Return the latest observed dividend/filing date across the feature panel."""
    candidates: list[pd.Timestamp] = []
    for col in ("latest_cum_date", "as_of_date", "filing_date"):
        if col in df.columns:
            parsed = pd.to_datetime(df[col], errors="coerce")
            mx = parsed.max()
            if pd.notna(mx):
                candidates.append(pd.Timestamp(mx))
    return max(candidates) if candidates else None


def _resolve_fy_completeness_mask(df: pd.DataFrame) -> pd.Series:
    """Identify completed IDX fiscal-year dividend cycles vs. interim-only in-progress FYs.

    In IDX, final RUPS/AGMS dividends for fiscal year ``Y`` are declared in March-June of
    ``Y + 1`` (and OJK POJK 15/2020 mandates annual RUPS within 6 months, by June 30 of
    ``Y + 1``). Partial interim-only rows prior to that window must not be compared against
    prior full-year DPS or scored as artificial ``>25%`` cuts.
    """
    if df.empty:
        return pd.Series(dtype=bool, index=df.index)

    if "is_fy_dividend_complete" in df.columns and df["is_fy_dividend_complete"].notna().any():
        return df["is_fy_dividend_complete"].fillna(False).astype(bool)

    if "latest_cum_date" not in df.columns or not df["latest_cum_date"].notna().any():
        return pd.Series(True, index=df.index, dtype=bool)

    cum_dates = pd.to_datetime(df["latest_cum_date"], errors="coerce")
    panel_as_of_ts = _resolve_panel_as_of_timestamp(df)
    years_series = pd.to_numeric(df["fiscal_year"], errors="coerce")

    flags: list[bool] = []
    for fy_raw, cum_ts in zip(years_series.tolist(), cum_dates.tolist(), strict=True):
        if pd.isna(fy_raw):
            flags.append(False)
            continue
        fy = int(fy_raw)
        rups_start = pd.Timestamp(year=fy + 1, month=3, day=1)
        ojk_deadline = pd.Timestamp(year=fy + 1, month=7, day=1)
        has_final_rups = pd.notna(cum_ts) and pd.Timestamp(cum_ts) >= rups_start
        window_closed = panel_as_of_ts is not None and panel_as_of_ts >= ojk_deadline
        flags.append(bool(has_final_rups or window_closed))

    return pd.Series(flags, index=df.index, dtype=bool)


def build_dividend_cut_labels(
    features_df: pd.DataFrame,
    *,
    cut_threshold: float = DIVIDEND_CUT_THRESHOLD,
    max_observed_fiscal_year: int | None = None,
) -> pd.DataFrame:
    """Attach causal ``label_dividend_cut`` (``>25%`` next-FY DPS drop or suspension).

    Zero lookahead leakage:
    - Incomplete in-progress fiscal years (interim-only payouts prior to the ``Y + 1``
      RUPS final dividend cycle) are excluded from the lookup table and stay unlabeled
      (``incomplete_in_progress_fy``) so full-year payouts are never falsely flagged as cuts.
    - Only completed fiscal years strictly below ``max_observed_fiscal_year`` are marked
      ``is_label_mature = True`` and eligible for supervised training/evaluation.
    - The latest completed fiscal year stays unlabeled (``is_label_mature = False``)
      and is used strictly for live forward risk scoring.
    """
    if features_df.empty:
        return features_df.copy()

    df = features_df.copy()
    df["ticker"] = df["ticker"].astype(str).map(normalize_idx_ticker)
    df["fiscal_year"] = pd.to_numeric(df["fiscal_year"], errors="coerce").astype("Int64")
    df["annual_dps"] = pd.to_numeric(df["annual_dps"], errors="coerce").fillna(0.0)
    df = df.dropna(subset=["fiscal_year"]).copy()
    df["fiscal_year"] = df["fiscal_year"].astype(int)

    complete_mask = _resolve_fy_completeness_mask(df)
    has_date_context = "latest_cum_date" in df.columns and df["latest_cum_date"].notna().any()
    panel_as_of_ts = _resolve_panel_as_of_timestamp(df) if has_date_context else None

    complete_df = df[complete_mask]
    if max_observed_fiscal_year is not None:
        panel_max_fy = int(max_observed_fiscal_year)
    elif not complete_df.empty:
        panel_max_fy = int(complete_df["fiscal_year"].max())
    else:
        panel_max_fy = int(df["fiscal_year"].max())

    tickers_col = [str(v) for v in df["ticker"].tolist()]
    years_col = [int(v) for v in df["fiscal_year"].tolist()]
    dps_col = [float(v) for v in df["annual_dps"].tolist()]
    complete_col = [bool(v) for v in complete_mask.tolist()]

    dps_lookup: dict[tuple[str, int], float] = {
        (tkr, fy): dps
        for tkr, fy, dps, is_comp in zip(tickers_col, years_col, dps_col, complete_col, strict=True)
        if is_comp
    }
    peers_per_fy: dict[int, int] = {}
    if not complete_df.empty:
        for fy_key, cnt_val in complete_df.groupby("fiscal_year")["ticker"].nunique().items():
            peers_per_fy[int(str(fy_key))] = int(cnt_val)
    max_peer_count = max(peers_per_fy.values(), default=0)
    completed_cycle_min_peers = max(2, math.ceil(0.5 * max_peer_count))

    next_dps_vals: list[float | None] = []
    next_chg_vals: list[float | None] = []
    labels: list[int | None] = []
    mature_flags: list[bool] = []
    reasons: list[str] = []

    for tkr, fy, curr_dps, is_comp in zip(
        tickers_col, years_col, dps_col, complete_col, strict=True
    ):
        if not is_comp:
            next_dps_vals.append(None)
            next_chg_vals.append(None)
            labels.append(None)
            mature_flags.append(False)
            reasons.append("incomplete_in_progress_fy")
            continue

        if fy >= panel_max_fy or curr_dps <= 0.0:
            next_dps_vals.append(None)
            next_chg_vals.append(None)
            labels.append(None)
            mature_flags.append(False)
            reasons.append("immature_latest_fy" if fy >= panel_max_fy else "no_current_dps")
            continue

        has_next_payout = (tkr, fy + 1) in dps_lookup
        next_fy_ojk_closed = panel_as_of_ts is None or panel_as_of_ts >= pd.Timestamp(
            year=fy + 2, month=7, day=1
        )
        next_fy_is_complete_cycle = (
            peers_per_fy.get(fy + 1, 0) >= completed_cycle_min_peers and next_fy_ojk_closed
        )
        if not has_next_payout and not next_fy_is_complete_cycle:
            next_dps_vals.append(None)
            next_chg_vals.append(None)
            labels.append(None)
            mature_flags.append(False)
            reasons.append("incomplete_next_fy_cycle")
            continue

        nxt = dps_lookup.get((tkr, fy + 1), 0.0)
        pct_change = (nxt - curr_dps) / curr_dps
        next_dps_vals.append(round(nxt, 4))
        next_chg_vals.append(round(pct_change * 100.0, 2))
        mature_flags.append(True)

        if nxt <= 0.0:
            labels.append(1)
            reasons.append("dividend_suspended")
        elif nxt < (1.0 - cut_threshold) * curr_dps:
            labels.append(1)
            reasons.append("dps_cut_gt_25pct")
        else:
            labels.append(0)
            reasons.append("dividend_sustained")

    df["next_fy_annual_dps"] = next_dps_vals
    df["next_fy_dps_change_pct"] = next_chg_vals
    df["is_label_mature"] = mature_flags
    df["label_dividend_cut"] = pd.Series(labels, index=df.index, dtype="Int64")
    df["label_reason"] = reasons
    return df.sort_values(["fiscal_year", "ticker"]).reset_index(drop=True)


def build_offline_dividend_training_dataset(
    *,
    seed: int = 42,
    cut_threshold: float = DIVIDEND_CUT_THRESHOLD,
) -> pd.DataFrame:
    """Build a deterministic, multi-sector synthetic IDX dividend panel (24 issuers x 6 FYs).

    Covers resilient banking blue chips (high structural DER without false cut penalties),
    steady consumer/telco dividend growers, cyclical commodity payers, and payout traps
    experiencing >25% dividend cuts or suspensions.
    """
    rng = np.random.default_rng(seed)
    issuers: list[tuple[str, str, bool, str]] = [
        # (ticker, sector, is_bank, archetype)
        ("BBCA", "Financials", True, "resilient_bank"),
        ("BBRI", "Financials", True, "resilient_bank"),
        ("BMRI", "Financials", True, "resilient_bank"),
        ("BBNI", "Financials", True, "resilient_bank"),
        ("BDMN", "Financials", True, "moderate_bank"),
        ("BNGA", "Financials", True, "resilient_bank"),
        ("BBTN", "Financials", True, "cyclical_cutter"),
        ("BJBR", "Financials", True, "moderate_bank"),
        ("TLKM", "Infrastructures", False, "steady_payer"),
        ("ASII", "Industrials", False, "cyclical_payer"),
        ("UNTR", "Industrials", False, "cyclical_payer"),
        ("ICBP", "Consumer Non-Cyclicals", False, "steady_payer"),
        ("INDF", "Consumer Non-Cyclicals", False, "steady_payer"),
        ("KLBF", "Healthcare", False, "steady_payer"),
        ("MYOR", "Consumer Non-Cyclicals", False, "steady_payer"),
        ("UNVR", "Consumer Non-Cyclicals", False, "payout_trap"),
        ("HMSP", "Consumer Non-Cyclicals", False, "payout_trap"),
        ("GGRM", "Consumer Non-Cyclicals", False, "payout_trap"),
        ("ITMG", "Energy", False, "cyclical_cutter"),
        ("PTBA", "Energy", False, "cyclical_cutter"),
        ("ADRO", "Energy", False, "cyclical_payer"),
        ("INTP", "Basic Materials", False, "moderate_corp"),
        ("SMGR", "Basic Materials", False, "payout_trap"),
        ("WIKA", "Infrastructures", False, "distressed_cutter"),
    ]
    years = [2019, 2020, 2021, 2022, 2023, 2024]
    records: list[dict[str, Any]] = []

    for ticker, sector, is_bank, archetype in issuers:
        dps = float(rng.uniform(120.0, 420.0))
        prev_dps: float | None = None
        dps_hist: list[float] = []
        prior_cuts: list[int] = []
        streak = 0

        for fy in years:
            # Determine next-year stress regime cleanly from archetype + deterministic cycle
            stressed_now = (
                (archetype == "payout_trap" and fy in {2020, 2022, 2023})
                or (archetype == "cyclical_cutter" and fy in {2020, 2023})
                or (archetype == "distressed_cutter" and fy >= 2020)
                or (archetype == "cyclical_payer" and fy == 2020)
            )
            cut_prev_year = (
                (archetype == "payout_trap" and fy in {2021, 2023, 2024})
                or (archetype == "cyclical_cutter" and fy in {2021, 2024})
                or (archetype == "distressed_cutter" and fy in {2021, 2022, 2023})
                or (archetype == "cyclical_payer" and fy == 2021)
            )

            if fy > years[0]:
                if cut_prev_year:
                    dps = max(12.0, dps * float(rng.uniform(0.35, 0.68)))
                elif archetype == "distressed_cutter" and fy == 2024:
                    dps = max(5.0, dps * 0.50)
                else:
                    dps = dps * float(rng.uniform(0.95, 1.18))

            streak = min(10, streak + 1)
            growth_yoy = (
                ((dps - prev_dps) / prev_dps) * 100.0
                if prev_dps is not None and prev_dps > 0.0
                else float(rng.uniform(-4.0, 12.0))
            )
            prior_3y = dps_hist[-3:]
            trend_3y = dps / (sum(prior_3y) / len(prior_3y)) if prior_3y else 1.0
            prior_cut_3y = sum(prior_cuts[-3:])

            if stressed_now:
                payout_ratio = float(rng.uniform(92.0, 165.0))
                cash_cov = float(rng.uniform(0.20, 0.85))
                roe = float(rng.uniform(-6.0, 9.5))
                rev_g = float(rng.uniform(-24.0, -3.0))
                ni_g = float(rng.uniform(-48.0, -12.0))
                accruals = float(rng.uniform(0.04, 0.19))
                altman_z = float(rng.uniform(0.4, 2.4))
                beneish_m = float(rng.uniform(-2.1, -0.7))
                st_debt = float(rng.uniform(1.6, 5.8))
                div_yield = float(rng.uniform(6.5, 14.5))
                der = float(rng.uniform(5.8, 9.5) if is_bank else rng.uniform(1.6, 4.2))
                roe_pctile = float(rng.uniform(5.0, 38.0))
                z_pctile = float(rng.uniform(5.0, 35.0))
            else:
                payout_ratio = float(rng.uniform(32.0, 74.0))
                cash_cov = float(rng.uniform(1.45, 3.80))
                roe = float(rng.uniform(12.5, 25.0))
                rev_g = float(rng.uniform(3.0, 19.0))
                ni_g = float(rng.uniform(4.0, 24.0))
                accruals = float(rng.uniform(-0.08, 0.03))
                altman_z = float(rng.uniform(3.6, 8.2))
                beneish_m = float(rng.uniform(-3.2, -2.0))
                st_debt = float(rng.uniform(0.05, 0.95))
                div_yield = float(rng.uniform(2.5, 7.2))
                der = float(rng.uniform(4.5, 7.2) if is_bank else rng.uniform(0.30, 1.25))
                roe_pctile = float(rng.uniform(52.0, 98.0))
                z_pctile = float(rng.uniform(50.0, 98.0))

            lev_assets = der / (1.0 + der)
            eq_assets = 1.0 - lev_assets
            filing_dt = date(fy + 1, 3, 25)
            cum_dt = date(fy + 1, 4, 22)

            records.append(
                {
                    "dividend_feature_key": f"{ticker}_{fy}",
                    "ticker": ticker,
                    "sector": sector,
                    "sub_sector": "Banks" if is_bank else sector,
                    "is_banking_sector": is_bank,
                    "fiscal_year": fy,
                    "matched_financial_fiscal_year": fy,
                    "matched_financial_quarter": 4,
                    "prior_fiscal_year": fy - 1 if fy > years[0] else None,
                    "filing_date": filing_dt,
                    "as_of_date": cum_dt,
                    "latest_cum_date": cum_dt,
                    "payout_events_count": 2 if is_bank else 1,
                    "annual_dps": round(dps, 4),
                    "prev_annual_dps": round(prev_dps, 4) if prev_dps is not None else None,
                    "dps_growth_yoy_pct": round(growth_yoy, 2),
                    "dps_3y_trend_ratio": round(trend_3y, 4),
                    "payout_ratio_pct": round(payout_ratio, 2),
                    "cash_payout_coverage": round(cash_cov, 4),
                    "dividend_streak_years": streak,
                    "prior_cut_count_3y": prior_cut_3y,
                    "dividend_yield_pct": round(div_yield, 2),
                    "roe_pct": round(roe, 2),
                    "der": round(der, 4),
                    "leverage_assets_ratio": round(lev_assets, 6),
                    "equity_to_assets_ratio": round(eq_assets, 6),
                    "rev_growth_yoy_pct": round(rev_g, 2),
                    "net_inc_growth_yoy_pct": round(ni_g, 2),
                    "accruals_ratio": round(accruals, 6),
                    "altman_z_score": round(altman_z, 4),
                    "beneish_m_score": round(beneish_m, 4),
                    "short_term_debt_pressure": round(st_debt, 4),
                    "altman_z_sector_pct": round(z_pctile, 2),
                    "roe_sector_pct": round(roe_pctile, 2),
                }
            )

            was_cut_curr = int(
                prev_dps is not None and prev_dps > 0.0 and dps < (1.0 - cut_threshold) * prev_dps
            )
            prior_cuts.append(was_cut_curr)
            dps_hist.append(dps)
            prev_dps = dps

    raw_df = pd.DataFrame(records)
    return build_dividend_cut_labels(raw_df, cut_threshold=cut_threshold)


class DuckDBDividendFeatureReader:
    """Reads Gold ``feat_dividend_safety`` from the local dbt-duckdb database."""

    def __init__(self, duckdb_path: Path) -> None:
        self._duckdb_path = duckdb_path

    def load_features(self) -> pd.DataFrame:
        if not self._duckdb_path.exists():
            raise FileNotFoundError(f"DuckDB database not found: {self._duckdb_path}")
        with duckdb.connect(str(self._duckdb_path), read_only=True) as conn:
            return conn.execute("SELECT * FROM feat_dividend_safety").df()


class S3DividendFeatureReader:
    """Reads Gold ``gold/feat_dividend_safety/`` Parquet partitions from S3/B2/R2/MinIO."""

    def __init__(
        self,
        settings: R2StorageSettings,
        *,
        s3_client: S3ObjectClientProtocol | None = None,
    ) -> None:
        self._settings = settings
        self._client = s3_client or _make_s3_client(settings)

    def load_features(self) -> pd.DataFrame:
        prefix = "gold/feat_dividend_safety/"
        resp = self._client.list_objects_v2(Bucket=self._settings.r2_bucket, Prefix=prefix)
        contents = resp.get("Contents", [])
        parquet_keys = sorted(
            str(obj["Key"]) for obj in contents if str(obj.get("Key", "")).endswith(".parquet")
        )
        if not parquet_keys:
            raise FileNotFoundError(
                f"No Gold feat_dividend_safety Parquet files found at "
                f"s3://{self._settings.r2_bucket}/{prefix}"
            )
        frames: list[pd.DataFrame] = []
        for key in parquet_keys:
            obj = self._client.get_object(Bucket=self._settings.r2_bucket, Key=key)
            body = obj["Body"].read()
            frames.append(pd.read_parquet(io.BytesIO(body)))
        return pd.concat(frames, ignore_index=True)


class FixtureDividendFeatureReader:
    """Deterministic offline ``feat_dividend_safety`` reader for local dev and unit tests."""

    def __init__(self, *, seed: int = 42) -> None:
        self._seed = seed

    def load_features(self) -> pd.DataFrame:
        df = build_offline_dividend_training_dataset(seed=self._seed)
        drop_cols = [c for c in DIVIDEND_FORBIDDEN_FEATURE_COLUMNS if c in df.columns]
        return df.drop(columns=drop_cols)


def _make_s3_client(settings: R2StorageSettings) -> S3ObjectClientProtocol:
    boto_cfg = BotoConfig(
        signature_version="s3v4",
        s3={"addressing_style": "path"},
        retries={"max_attempts": 3, "mode": "standard"},
    )
    client: S3ObjectClientProtocol = boto3.client(
        "s3",
        endpoint_url=settings.r2_endpoint_url,
        aws_access_key_id=settings.r2_access_key_id,
        aws_secret_access_key=settings.r2_secret_access_key,
        region_name=settings.r2_region,
        config=boto_cfg,
    )
    return client


def build_dividend_feature_reader(
    settings: DividendSafetySettings,
    *,
    source: Literal["auto", "duckdb", "s3", "fixtures"] = "auto",
    s3_client: S3ObjectClientProtocol | None = None,
) -> DividendFeatureReaderProtocol:
    """Select the appropriate Gold ``feat_dividend_safety`` feature reader."""
    env_mode: Literal["local", "prod"] = "prod" if settings.app_env == "prod" else "local"
    if source == "fixtures":
        return FixtureDividendFeatureReader()
    if source == "duckdb":
        resolved = resolve_duckdb_path(settings.to_label_builder_settings(), env_mode)
        if resolved is None:
            raise FileNotFoundError(
                f"No DuckDB database found for env={env_mode!r} "
                f"(DBT_DUCKDB_PATH={settings.dbt_duckdb_path!r})"
            )
        return DuckDBDividendFeatureReader(resolved)
    if source == "s3":
        return S3DividendFeatureReader(settings.to_r2_storage_settings(), s3_client=s3_client)

    # auto: prefer DuckDB when present in local mode; prefer S3 in prod mode.
    duckdb_path = resolve_duckdb_path(settings.to_label_builder_settings(), env_mode)
    if settings.app_env != "prod" and duckdb_path is not None and duckdb_path.exists():
        try:
            reader = DuckDBDividendFeatureReader(duckdb_path)
            if not reader.load_features().empty:
                return reader
        except Exception as exc:
            logger.debug("dividend_ml.duckdb_auto_fallback", error=str(exc))

    try:
        s3_reader = S3DividendFeatureReader(settings.to_r2_storage_settings(), s3_client=s3_client)
        if not s3_reader.load_features().empty:
            return s3_reader
    except Exception as exc:
        logger.warning("dividend_ml.s3_auto_fallback_to_fixtures", error=str(exc))

    return FixtureDividendFeatureReader()


def _fit_dividend_lgbm(
    x_train: pd.DataFrame,
    y_train: np.ndarray[Any, np.dtype[np.int_]],
    hyperparams: LightGBMHyperparams,
) -> tuple[lgb.LGBMClassifier, float]:
    scale_pos = compute_scale_pos_weight(y_train, max_weight=hyperparams.max_scale_pos_weight)
    clf = lgb.LGBMClassifier(
        objective="binary",
        n_estimators=hyperparams.n_estimators,
        learning_rate=hyperparams.learning_rate,
        num_leaves=hyperparams.num_leaves,
        max_depth=hyperparams.max_depth,
        min_child_samples=min(hyperparams.min_child_samples, max(2, len(y_train) // 4)),
        subsample=hyperparams.subsample,
        subsample_freq=1,
        colsample_bytree=hyperparams.colsample_bytree,
        reg_alpha=hyperparams.reg_alpha,
        reg_lambda=hyperparams.reg_lambda,
        scale_pos_weight=scale_pos,
        random_state=hyperparams.random_state,
        n_jobs=1,
        verbose=-1,
    )
    clf.fit(x_train, y_train)
    return clf, scale_pos


def _find_balanced_chronological_holdout_year(mature: pd.DataFrame) -> int | None:
    """Return latest split year where BOTH train (<yr) and holdout (>=yr) have both classes."""
    if mature.empty:
        return None
    distinct_years = sorted(int(y) for y in mature["fiscal_year"].unique())
    if len(distinct_years) < 2:
        return None
    for candidate_yr in reversed(distinct_years[1:]):
        train_y = mature.loc[mature["fiscal_year"] < candidate_yr, "label_dividend_cut"]
        test_y = mature.loc[mature["fiscal_year"] >= candidate_yr, "label_dividend_cut"]
        if (
            train_y.nunique() >= 2
            and test_y.nunique() >= 2
            and int((train_y == 1).sum()) >= 2
            and int((train_y == 0).sum()) >= 2
        ):
            return candidate_yr
    return None


def _has_valid_chronological_dividend_split(mature: pd.DataFrame) -> bool:
    """Check whether real mature dividend labels support calibrated out-of-time validation."""
    if (
        len(mature) < MIN_MATURE_ROWS_REAL_ONLY
        or mature["label_dividend_cut"].nunique() < 2
        or mature["fiscal_year"].nunique() < 2
    ):
        return False
    return _find_balanced_chronological_holdout_year(mature) is not None


def train_and_evaluate_dividend_model(
    labeled_df: pd.DataFrame,
    *,
    feature_columns: Sequence[str] = DIVIDEND_FEATURE_COLUMNS,
    hyperparams: LightGBMHyperparams | None = None,
    dataset_mode: Literal["real_only", "real_plus_prior", "fixtures"] = "real_only",
    cut_threshold: float = DIVIDEND_CUT_THRESHOLD,
) -> DividendTrainingResult:
    """Train and chronologically validate the v1.5 LightGBM dividend-cut predictor."""
    cols = validate_no_dividend_leakage_columns(feature_columns)
    hp = hyperparams or LightGBMHyperparams(
        n_estimators=120,
        learning_rate=0.05,
        num_leaves=15,
        max_depth=4,
        min_child_samples=5,
    )

    mature = labeled_df[
        labeled_df["is_label_mature"].astype(bool) & labeled_df["label_dividend_cut"].notna()
    ].copy()
    mature["fiscal_year"] = mature["fiscal_year"].astype(int)
    mature["label_dividend_cut"] = mature["label_dividend_cut"].astype(int)

    resolved_mode = dataset_mode
    if not _has_valid_chronological_dividend_split(mature):
        logger.warning(
            "dividend_ml.supplemented_with_offline_prior",
            real_mature_rows=len(mature),
            real_positives=int((mature["label_dividend_cut"] == 1).sum())
            if not mature.empty
            else 0,
            real_negatives=int((mature["label_dividend_cut"] == 0).sum())
            if not mature.empty
            else 0,
            real_unique_years=int(mature["fiscal_year"].nunique()) if not mature.empty else 0,
        )
        prior_df = build_offline_dividend_training_dataset(cut_threshold=cut_threshold)
        prior_mature = prior_df[
            prior_df["is_label_mature"].astype(bool) & prior_df["label_dividend_cut"].notna()
        ].copy()
        prior_mature["fiscal_year"] = prior_mature["fiscal_year"].astype(int)
        prior_mature["label_dividend_cut"] = prior_mature["label_dividend_cut"].astype(int)
        if not mature.empty:
            # Tag real rows so they stay intact without colliding with synthetic keys
            mature_real = mature.copy()
            mature_real["ticker"] = mature_real["ticker"].astype(str) + "_REAL"
            mature = pd.concat([prior_mature, mature_real], ignore_index=True)
            resolved_mode = "real_plus_prior"
        else:
            mature = prior_mature
            resolved_mode = "fixtures"

    mature = mature.sort_values(["fiscal_year", "ticker"]).reset_index(drop=True)
    distinct_years = sorted(int(y) for y in mature["fiscal_year"].unique())
    if len(distinct_years) < 2:
        raise ValueError("Need at least 2 distinct mature fiscal years for chronological holdout")

    # Chronological holdout: latest mature split year where BOTH train & holdout have both classes
    balanced_yr = _find_balanced_chronological_holdout_year(mature)
    holdout_year = balanced_yr if balanced_yr is not None else distinct_years[-1]

    train_holdout_df = mature[mature["fiscal_year"] < holdout_year].copy()
    test_holdout_df = mature[mature["fiscal_year"] >= holdout_year].copy()
    if train_holdout_df.empty or test_holdout_df.empty:
        raise ValueError("Chronological holdout split produced an empty partition")

    # Expanding-window chronological CV across earlier mature years
    cv_folds: list[FoldEvaluationResult] = []
    train_years = sorted(int(y) for y in train_holdout_df["fiscal_year"].unique())
    for fold_idx, val_year in enumerate(train_years[1:], start=1):
        tr_df = train_holdout_df[train_holdout_df["fiscal_year"] < val_year]
        va_df = train_holdout_df[train_holdout_df["fiscal_year"] == val_year]
        y_tr = tr_df["label_dividend_cut"].to_numpy(dtype=int)
        y_va = va_df["label_dividend_cut"].to_numpy(dtype=int)
        if len(np.unique(y_tr)) < 2 or len(np.unique(y_va)) < 2:
            continue
        x_tr = prepare_feature_matrix(tr_df, cols)
        x_va = prepare_feature_matrix(va_df, cols)
        fold_model, fold_spw = _fit_dividend_lgbm(x_tr, y_tr, hp)
        va_probs = _predict_cut_proba(fold_model, x_va)
        metrics = compute_classification_metrics(y_va, va_probs, threshold=0.50)
        cv_folds.append(
            FoldEvaluationResult(
                fold_index=fold_idx,
                train_rows=len(tr_df),
                val_rows=len(va_df),
                train_positives=int(np.sum(y_tr == 1)),
                val_positives=int(np.sum(y_va == 1)),
                train_max_date=f"{val_year - 1}-12-31",
                val_min_date=f"{val_year}-01-01",
                val_max_date=f"{val_year}-12-31",
                scale_pos_weight=fold_spw,
                metrics=metrics,
            )
        )

    # Out-of-time holdout evaluation
    x_tr_h = prepare_feature_matrix(train_holdout_df, cols)
    y_tr_h = train_holdout_df["label_dividend_cut"].to_numpy(dtype=int)
    x_te_h = prepare_feature_matrix(test_holdout_df, cols)
    y_te_h = test_holdout_df["label_dividend_cut"].to_numpy(dtype=int)
    holdout_model, _ = _fit_dividend_lgbm(x_tr_h, y_tr_h, hp)
    holdout_probs = _predict_cut_proba(holdout_model, x_te_h)
    holdout_metrics = compute_classification_metrics(y_te_h, holdout_probs, threshold=0.50)

    cv_roc_mean: float | None
    if cv_folds:
        cv_pr_mean = float(np.mean([f.metrics.pr_auc for f in cv_folds]))
        roc_vals = [f.metrics.roc_auc for f in cv_folds if f.metrics.roc_auc is not None]
        cv_roc_mean = float(np.mean(roc_vals)) if roc_vals else None
        cv_brier_mean = float(np.mean([f.metrics.brier_score for f in cv_folds]))
    else:
        cv_pr_mean = holdout_metrics.pr_auc
        cv_roc_mean = holdout_metrics.roc_auc
        cv_brier_mean = holdout_metrics.brier_score

    # Refit final production candidate on all mature chronological rows
    x_all = prepare_feature_matrix(mature, cols)
    y_all = mature["label_dividend_cut"].to_numpy(dtype=int)
    final_model, _ = _fit_dividend_lgbm(x_all, y_all, hp)
    raw_imp = final_model.feature_importances_
    importances = {col: float(raw_imp[idx]) for idx, col in enumerate(cols)}

    positives = int((mature["label_dividend_cut"] == 1).sum())
    negatives = int((mature["label_dividend_cut"] == 0).sum())
    summary = DividendDatasetSummary(
        total_rows=len(labeled_df),
        mature_rows=len(mature),
        positive_cuts=positives,
        negative_sustained=negatives,
        positive_rate=round(positives / max(len(mature), 1), 6),
        min_fiscal_year=int(mature["fiscal_year"].min()),
        max_fiscal_year=int(labeled_df["fiscal_year"].max())
        if not labeled_df.empty
        else int(mature["fiscal_year"].max()),
        max_mature_fiscal_year=int(mature["fiscal_year"].max()),
        cut_threshold=cut_threshold,
        dataset_mode=resolved_mode,
        dataset_sha256=compute_dividend_dataset_watermark(mature),
    )

    return DividendTrainingResult(
        model=final_model,
        feature_columns=cols,
        hyperparams=hp,
        dataset_summary=summary,
        cv_folds=cv_folds,
        cv_pr_auc_mean=round(cv_pr_mean, 6),
        cv_roc_auc_mean=round(cv_roc_mean, 6) if cv_roc_mean is not None else None,
        cv_brier_mean=round(cv_brier_mean, 6),
        holdout_metrics=holdout_metrics,
        holdout_train_max_year=int(train_holdout_df["fiscal_year"].max()),
        holdout_test_min_year=int(test_holdout_df["fiscal_year"].min()),
        feature_importances=importances,
    )


def build_dividend_inference_bundle(
    result: DividendTrainingResult,
    *,
    model_version: str,
    run_id: str,
) -> dict[str, Any]:
    """Build a self-contained joblib bundle for v1.5 dividend sustainability scoring."""
    return {
        "model": result.model,
        "feature_columns": list(result.feature_columns),
        "model_version": model_version,
        "mlflow_run_id": run_id,
        "dataset_sha256": result.dataset_summary.dataset_sha256,
        "dataset_mode": result.dataset_summary.dataset_mode,
        "cut_threshold": result.dataset_summary.cut_threshold,
        "trained_at_utc": datetime.now(tz=UTC).isoformat(),
        "risk_thresholds": dict(DEFAULT_DIVIDEND_SAFETY_THRESHOLDS),
        "safety_thresholds": dict(DEFAULT_DIVIDEND_SAFETY_THRESHOLDS),
        "metrics": {
            "cv_pr_auc_mean": result.cv_pr_auc_mean,
            "cv_roc_auc_mean": result.cv_roc_auc_mean,
            "cv_brier_mean": result.cv_brier_mean,
            "holdout_pr_auc": result.holdout_metrics.pr_auc,
            "holdout_roc_auc": result.holdout_metrics.roc_auc,
            "holdout_brier_score": result.holdout_metrics.brier_score,
        },
        "library_versions": {
            "lightgbm": lgb.__version__,
            "scikit_learn": sklearn.__version__,
        },
    }


def log_dividend_run_to_mlflow(
    result: DividendTrainingResult,
    sample_features_df: pd.DataFrame,
    *,
    settings: DividendSafetySettings,
    env_mode: Literal["local", "prod"] = "local",
    upload_bundle_s3: bool = False,
    s3_client: S3ObjectClientProtocol | None = None,
) -> DividendLoggedRunResult:
    """Log v1.5 dividend-cut LightGBM run, metrics, artifacts, and ``@staging`` alias to MLflow."""
    train_cfg = settings.to_dividend_training_settings()
    configure_mlflow_s3_env(train_cfg)
    _ensure_sqlite_parent_dir(train_cfg.mlflow_tracking_uri)
    mlflow.set_tracking_uri(train_cfg.mlflow_tracking_uri)

    client = MlflowClient(tracking_uri=train_cfg.mlflow_tracking_uri)
    existing_exp = client.get_experiment_by_name(train_cfg.mlflow_experiment_name)
    if existing_exp is None:
        experiment_id = client.create_experiment(
            name=train_cfg.mlflow_experiment_name,
            artifact_location=train_cfg.mlflow_artifact_root,
        )
    else:
        experiment_id = existing_exp.experiment_id

    register_enabled = _supports_model_registry(train_cfg.mlflow_tracking_uri)
    registered_name = train_cfg.mlflow_model_name if register_enabled else None

    x_sample = prepare_feature_matrix(sample_features_df.head(5), result.feature_columns)
    y_sample_prob = _predict_cut_proba(result.model, x_sample)
    signature = infer_signature(x_sample, y_sample_prob)
    pip_reqs = [
        f"lightgbm=={lgb.__version__}",
        f"scikit-learn=={sklearn.__version__}",
        "skops",
    ]

    with mlflow.start_run(
        experiment_id=experiment_id,
        run_name=f"lgbm-dividend-{env_mode}-{datetime.now(tz=UTC).strftime('%Y%m%dT%H%M%SZ')}",
    ) as active_run:
        run_id = active_run.info.run_id
        mlflow.set_tags(
            {
                "product": "arthala-id",
                "author": "Robit Al Hazmi",
                "model_family": "v1.5-dividend-sustainability",
                "env": env_mode,
                "dataset_mode": result.dataset_summary.dataset_mode,
                "dataset_sha256": result.dataset_summary.dataset_sha256,
                "cut_threshold": str(result.dataset_summary.cut_threshold),
                "holdout_train_max_year": str(result.holdout_train_max_year),
                "holdout_test_min_year": str(result.holdout_test_min_year),
            }
        )
        mlflow.log_params(
            {
                **{f"lgbm_{k}": v for k, v in result.hyperparams.model_dump().items()},
                "n_features": len(result.feature_columns),
                "mature_rows": result.dataset_summary.mature_rows,
                "positive_cuts": result.dataset_summary.positive_cuts,
                "dataset_mode": result.dataset_summary.dataset_mode,
                "cut_threshold": result.dataset_summary.cut_threshold,
            }
        )
        logged_metrics: dict[str, float] = {
            "cv_pr_auc_mean": result.cv_pr_auc_mean,
            "cv_brier_mean": result.cv_brier_mean,
            "holdout_pr_auc": result.holdout_metrics.pr_auc,
            "holdout_brier_score": result.holdout_metrics.brier_score,
            "holdout_precision": result.holdout_metrics.precision_at_50,
            "holdout_recall": result.holdout_metrics.recall_at_50,
            "holdout_f1": result.holdout_metrics.f1_at_50,
        }
        if result.cv_roc_auc_mean is not None:
            logged_metrics["cv_roc_auc_mean"] = result.cv_roc_auc_mean
        if result.holdout_metrics.roc_auc is not None:
            logged_metrics["holdout_roc_auc"] = result.holdout_metrics.roc_auc
        mlflow.log_metrics(logged_metrics)

        model_info = mlflow.lightgbm.log_model(
            lgb_model=result.model,
            name="model",
            serialization_format="skops",
            signature=signature,
            input_example=x_sample.head(2),
            pip_requirements=pip_reqs,
            registered_model_name=registered_name,
        )

        registered_version: str | None = None
        if register_enabled and registered_name is not None:
            raw_ver = getattr(model_info, "registered_model_version", None)
            if raw_ver is not None:
                registered_version = str(raw_ver)
            else:
                versions = client.search_model_versions(f"run_id='{run_id}'")
                if versions:
                    registered_version = str(versions[0].version)
            if registered_version is not None:
                client.set_registered_model_alias(
                    name=registered_name,
                    alias=STAGING_ALIAS,
                    version=registered_version,
                )

        model_version = _clamp_model_version(
            f"{train_cfg.mlflow_model_name}-v{registered_version or run_id[:8]}"
        )
        bundle = build_dividend_inference_bundle(
            result,
            model_version=model_version,
            run_id=run_id,
        )

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            bundle_path = tmp_path / "model_bundle.joblib"
            joblib.dump(bundle, bundle_path, compress=3)
            mlflow.log_artifact(str(bundle_path), artifact_path="inference_bundle")

            meta_path = tmp_path / "dividend_feature_schema.json"
            meta_path.write_text(
                json.dumps(
                    {
                        "feature_columns": list(result.feature_columns),
                        "safety_thresholds": DEFAULT_DIVIDEND_SAFETY_THRESHOLDS,
                        "feature_importances": result.feature_importances,
                        "dataset_summary": result.dataset_summary.model_dump(),
                    },
                    indent=2,
                ),
                encoding="utf-8",
            )
            mlflow.log_artifact(str(meta_path), artifact_path="metadata")

        bundle_s3_uri: str | None = None
        if upload_bundle_s3:
            bundle_s3_uri = upload_inference_bundle_s3(
                bundle,
                settings=train_cfg.to_r2_storage_settings(),
                model_name=train_cfg.mlflow_model_name,
                run_id=run_id,
                s3_client=s3_client,
            )

    logger.info(
        "dividend_ml.mlflow_run_logged",
        run_id=run_id,
        model_name=train_cfg.mlflow_model_name,
        registered_version=registered_version,
        holdout_pr_auc=result.holdout_metrics.pr_auc,
        dataset_mode=result.dataset_summary.dataset_mode,
    )
    return DividendLoggedRunResult(
        run_id=run_id,
        experiment_id=experiment_id,
        model_uri=model_info.model_uri,
        registered_model_name=registered_name,
        registered_model_version=registered_version,
        bundle_s3_uri=bundle_s3_uri,
    )


def load_production_dividend_model(
    settings: DividendSafetySettings,
    *,
    model_source: Literal["auto", "mlflow", "s3", "local"] = "auto",
    bundle_path: Path | None = None,
    s3_client: S3ObjectClientProtocol | None = None,
) -> LoadedProductionModel:
    """Load the active ``@production`` v1.5 dividend-cut LightGBM bundle."""
    train_cfg = settings.to_dividend_training_settings()
    model_name = train_cfg.mlflow_model_name
    errors: list[str] = []

    def _from_bundle_dict(
        bundle: dict[str, Any],
        *,
        source_tag: Literal["mlflow", "s3", "local_bundle"],
    ) -> LoadedProductionModel:
        if "model" not in bundle:
            raise ValueError("Dividend model bundle missing 'model' key")
        cols = validate_no_dividend_leakage_columns(
            bundle.get("feature_columns", DIVIDEND_FEATURE_COLUMNS)
        )
        raw_thresh = bundle.get("safety_thresholds") or bundle.get("risk_thresholds") or {}
        thresholds = {
            "watch": float(raw_thresh.get("watch", DEFAULT_DIVIDEND_SAFETY_THRESHOLDS["watch"])),
            "at_risk": float(
                raw_thresh.get("at_risk", DEFAULT_DIVIDEND_SAFETY_THRESHOLDS["at_risk"])
            ),
        }
        ver = str(bundle.get("model_version") or _clamp_model_version(f"{model_name}-prod"))
        return LoadedProductionModel(
            model=bundle["model"],
            feature_columns=cols,
            risk_thresholds=thresholds,
            model_version=ver,
            run_id=str(bundle.get("run_id") or bundle.get("mlflow_run_id") or "") or None,
            source=source_tag,
        )

    if model_source in {"local", "auto"} and bundle_path is not None and bundle_path.exists():
        loaded_local = joblib.load(bundle_path)
        if isinstance(loaded_local, dict):
            return _from_bundle_dict(loaded_local, source_tag="local_bundle")

    if model_source in {"mlflow", "auto"} and _supports_model_registry(
        train_cfg.mlflow_tracking_uri
    ):
        try:
            configure_mlflow_s3_env(train_cfg)
            _ensure_sqlite_parent_dir(train_cfg.mlflow_tracking_uri)
            mlflow.set_tracking_uri(train_cfg.mlflow_tracking_uri)
            client = MlflowClient(tracking_uri=train_cfg.mlflow_tracking_uri)
            mv = client.get_model_version_by_alias(model_name, PRODUCTION_ALIAS)
            with tempfile.TemporaryDirectory() as tmp_dir:
                try:
                    art_path = client.download_artifacts(
                        run_id=str(mv.run_id),
                        path="inference_bundle/model_bundle.joblib",
                        dst_path=tmp_dir,
                    )
                    bundle_obj = joblib.load(art_path)
                    if isinstance(bundle_obj, dict) and "model" in bundle_obj:
                        bundle_obj.setdefault(
                            "model_version",
                            _clamp_model_version(f"{model_name}-v{mv.version}"),
                        )
                        return _from_bundle_dict(bundle_obj, source_tag="mlflow")
                except Exception as exc:
                    logger.debug("dividend_ml.mlflow_bundle_download_fallback", error=str(exc))
            model = mlflow.lightgbm.load_model(f"models:/{model_name}@{PRODUCTION_ALIAS}")
            return LoadedProductionModel(
                model=model,
                feature_columns=DIVIDEND_FEATURE_COLUMNS,
                risk_thresholds=dict(DEFAULT_DIVIDEND_SAFETY_THRESHOLDS),
                model_version=_clamp_model_version(f"{model_name}-v{mv.version}"),
                run_id=str(mv.run_id),
                source="mlflow",
            )
        except (MlflowException, Exception) as exc:
            errors.append(f"mlflow: {exc}")

    if model_source in {"s3", "auto"}:
        try:
            r2 = train_cfg.to_r2_storage_settings()
            client_s3 = s3_client or _make_s3_client(r2)
            bundle_key, _ = build_production_bundle_keys(model_name)
            obj = client_s3.get_object(Bucket=r2.r2_bucket, Key=bundle_key)
            loaded_s3 = joblib.load(io.BytesIO(obj["Body"].read()))
            if isinstance(loaded_s3, dict):
                return _from_bundle_dict(loaded_s3, source_tag="s3")
        except (ClientError, Exception) as exc:
            errors.append(f"s3: {exc}")

    raise ProductionModelNotFoundError(
        f"No promoted @production dividend sustainability model found for '{model_name}' "
        f"(model_source={model_source}): {'; '.join(errors)}"
    )


def select_latest_dividend_features_per_ticker(features_df: pd.DataFrame) -> pd.DataFrame:
    """Keep strictly the latest completed fiscal-year ``feat_dividend_safety`` row per ticker.

    Incomplete in-progress fiscal years (interim-only payouts prior to the March-June
    RUPS final dividend season) are deprioritized whenever a ticker has at least one
    completed full-year dividend cycle so live scoring never treats interim payouts as
    artificial ``>25%`` dividend cuts.
    """
    if features_df.empty:
        return features_df.copy()
    df = features_df.copy()
    df["ticker"] = df["ticker"].astype(str).map(normalize_idx_ticker)
    df["fiscal_year"] = pd.to_numeric(df["fiscal_year"], errors="coerce").fillna(0).astype(int)
    df["_is_fy_complete"] = _resolve_fy_completeness_mask(df).astype(int)
    sort_cols = ["ticker", "_is_fy_complete", "fiscal_year"]
    if "filing_date" in df.columns:
        sort_cols.append("filing_date")
    return (
        df.sort_values(sort_cols, ascending=True)
        .drop_duplicates(subset=["ticker"], keep="last")
        .drop(columns=["_is_fy_complete"])
        .sort_values("ticker")
        .reset_index(drop=True)
    )


def write_dividend_predictions_s3(
    predictions_df: pd.DataFrame,
    *,
    settings: R2StorageSettings,
    run_date: date | None = None,
    s3_client: S3ObjectClientProtocol | None = None,
) -> str:
    """Archive daily v1.5 dividend safety predictions to Gold Parquet on S3/B2/R2."""
    dt_str = (run_date or datetime.now(tz=UTC).date()).isoformat()
    key = f"gold/pred_dividend_safety/dt={dt_str}/data.parquet"
    buf = io.BytesIO()
    predictions_df.to_parquet(buf, index=False)
    client = s3_client or _make_s3_client(settings)
    client.put_object(
        Bucket=settings.r2_bucket,
        Key=key,
        Body=buf.getvalue(),
        ContentType="application/octet-stream",
    )
    return f"s3://{settings.r2_bucket}/{key}"


class PostgresDividendScoreWriter:
    """PgBouncer-safe Neon Postgres writer updating ``fct_dividend_calendar`` safety columns."""

    def __init__(self, postgres_url: str) -> None:
        self._postgres_url = postgres_url

    def update_dividend_safety_scores(self, rows: Sequence[tuple[Any, ...]]) -> int:
        if not rows:
            return 0
        updated = 0
        with (
            psycopg.connect(self._postgres_url, prepare_threshold=None) as conn,
            conn.cursor() as cur,
        ):
            cur.execute(SQL_ENSURE_DIVIDEND_CUT_PROB_COL)
            for row in rows:
                cur.execute(SQL_UPDATE_DIVIDEND_SAFETY, row)
                updated += max(cur.rowcount, 0)
            conn.commit()
        return updated


class BatchDividendSafetyScorer:
    """Batch LightGBM + SHAP scorer updating ``fct_dividend_calendar`` & Gold Parquet."""

    def __init__(
        self,
        *,
        settings: DividendSafetySettings,
        feature_reader: DividendFeatureReaderProtocol,
        score_writer: DividendScoreWriterProtocol,
        run_store: PipelineRunStoreProtocol | None = None,
        s3_client: S3ObjectClientProtocol | None = None,
    ) -> None:
        self._settings = settings
        self._feature_reader = feature_reader
        self._score_writer = score_writer
        self._run_store = run_store
        self._s3_client = s3_client

    def run(
        self,
        *,
        model_source: Literal["auto", "mlflow", "s3", "local"] = "auto",
        bundle_path: Path | None = None,
        allow_missing_model: bool = False,
        write_predictions_s3: bool = False,
    ) -> DividendBatchScoreSummary:
        """Score latest dividend sustainability risk per issuer and update Neon calendar rows."""
        run_id = (
            self._run_store.start_run(PIPELINE_NAME_DIVIDEND_SAFETY_SCORE)
            if self._run_store is not None
            else f"local-{datetime.now(tz=UTC).strftime('%Y%m%dT%H%M%SZ')}"
        )

        try:
            loaded_model = load_production_dividend_model(
                self._settings,
                model_source=model_source,
                bundle_path=bundle_path,
                s3_client=self._s3_client,
            )
        except ProductionModelNotFoundError as exc:
            if allow_missing_model:
                logger.warning("dividend_ml.score_skipped_missing_model", reason=str(exc))
                if self._run_store is not None:
                    self._run_store.finish_run(
                        run_id,
                        status="SUCCESS",
                        rows_processed=0,
                        rows_quarantined=0,
                        watermark_value="skipped:no_production_model",
                    )
                return DividendBatchScoreSummary(
                    run_id=run_id,
                    status="SKIPPED",
                    watermark_value="skipped:no_production_model",
                )
            if self._run_store is not None:
                self._run_store.finish_run(
                    run_id,
                    status="FAILED",
                    rows_processed=0,
                    rows_quarantined=0,
                    watermark_value="failed:missing_model",
                )
            raise

        try:
            raw_features = self._feature_reader.load_features()
            latest_df = select_latest_dividend_features_per_ticker(raw_features)
            if latest_df.empty:
                if self._run_store is not None:
                    self._run_store.finish_run(
                        run_id,
                        status="SUCCESS",
                        rows_processed=0,
                        rows_quarantined=0,
                        watermark_value="empty_features",
                    )
                return DividendBatchScoreSummary(
                    run_id=run_id,
                    status="SKIPPED",
                    model_version=loaded_model.model_version,
                    model_source=loaded_model.source,
                    watermark_value="empty_features",
                )

            x_matrix = prepare_feature_matrix(latest_df, loaded_model.feature_columns)
            probs = _predict_cut_proba(loaded_model.model, x_matrix)

            tier_counts: dict[str, int] = {"SAFE": 0, "WATCH": 0, "AT_RISK": 0}
            db_params: list[tuple[Any, ...]] = []
            pred_records: list[dict[str, Any]] = []
            scored_at = datetime.now(tz=UTC)

            for pos in range(len(latest_df)):
                row = latest_df.iloc[pos]
                cut_prob = float(np.clip(float(probs[pos]), 0.0, 1.0))
                tier = classify_dividend_safety_tier(
                    cut_prob,
                    thresholds=loaded_model.risk_thresholds,
                )
                tier_counts[tier] += 1
                ML_DIVIDEND_SCORE_ROWS_TOTAL.labels(safety_tier=tier).inc()

                en_drivers, id_drivers = explain_dividend_prediction(
                    loaded_model.model,
                    latest_df.iloc[[pos]],
                    feature_columns=loaded_model.feature_columns,
                    top_k=3,
                )
                ticker = str(row["ticker"])
                db_params.append((tier, round(cut_prob, 5), ticker))
                pred_records.append(
                    {
                        "ticker": ticker,
                        "fiscal_year": int(row["fiscal_year"]),
                        "dividend_cut_prob": round(cut_prob, 5),
                        "dividend_safety_tier": tier,
                        "shap_top3_en": json.dumps([d.model_dump() for d in en_drivers]),
                        "shap_top3_id": json.dumps([d.model_dump() for d in id_drivers]),
                        "model_version": loaded_model.model_version,
                        "scored_at_utc": scored_at.isoformat(),
                    }
                )

            rows_updated = self._score_writer.update_dividend_safety_scores(db_params)
            s3_uri: str | None = None
            if write_predictions_s3 and pred_records:
                s3_uri = write_dividend_predictions_s3(
                    pd.DataFrame(pred_records),
                    settings=self._settings.to_r2_storage_settings(),
                    run_date=scored_at.date(),
                    s3_client=self._s3_client,
                )

            watermark = f"{loaded_model.model_version}@{scored_at.date().isoformat()}"
            if self._run_store is not None:
                self._run_store.finish_run(
                    run_id,
                    status="SUCCESS",
                    rows_processed=len(db_params),
                    rows_quarantined=0,
                    watermark_value=watermark,
                )

            logger.info(
                "dividend_ml.batch_score_completed",
                model_version=loaded_model.model_version,
                tickers_scored=len(db_params),
                calendar_rows_updated=rows_updated,
                tier_counts=tier_counts,
            )
            return DividendBatchScoreSummary(
                run_id=run_id,
                status="SUCCESS",
                model_version=loaded_model.model_version,
                model_source=loaded_model.source,
                tickers_scored=len(db_params),
                calendar_rows_updated=rows_updated,
                tier_counts=tier_counts,
                watermark_value=watermark,
                predictions_s3_uri=s3_uri,
            )
        except Exception:
            if self._run_store is not None:
                self._run_store.finish_run(
                    run_id,
                    status="FAILED",
                    rows_processed=0,
                    rows_quarantined=0,
                    watermark_value="failed:exception",
                )
            raise


def load_dividend_safety_settings(env_mode: Literal["local", "prod"]) -> DividendSafetySettings:
    """Load ``DividendSafetySettings`` honoring ``.env.local`` / ``.env.prod`` safety guards."""
    env_file = Path(f".env.{env_mode}")
    file_vals: dict[str, str] = {}
    if env_file.exists():
        file_vals = {str(k): str(v) for k, v in dotenv_values(env_file).items() if v is not None}
    settings = DividendSafetySettings(**{k: v for k, v in file_vals.items()})
    settings.app_env = env_mode
    if env_mode == "local":
        assert_local_r2_endpoint(settings.r2_endpoint_url)
    return settings


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m pipelines.ml.dividend_safety",
        description="Train, gate-promote, and batch-score Arthala ID v1.5 dividend cut predictor.",
    )
    parser.add_argument(
        "--action",
        choices=("train", "promote", "score", "all"),
        default="all",
        help="Pipeline stage(s) to execute (default: all).",
    )
    parser.add_argument("--env", choices=("local", "prod"), default="local")
    parser.add_argument("--source", choices=("auto", "duckdb", "s3", "fixtures"), default="auto")
    parser.add_argument(
        "--model-source",
        choices=("auto", "mlflow", "s3", "local"),
        default="auto",
    )
    parser.add_argument("--bundle-path", type=Path, default=None)
    parser.add_argument("--cut-threshold", type=float, default=DIVIDEND_CUT_THRESHOLD)
    parser.add_argument("--n-estimators", type=int, default=120)
    parser.add_argument("--min-improvement", type=float, default=0.0)
    parser.add_argument("--allow-tie-brier", action="store_true")
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--upload-bundle-s3", action="store_true")
    parser.add_argument("--publish-bundle-s3", action="store_true")
    parser.add_argument("--write-predictions-s3", action="store_true")
    parser.add_argument("--allow-missing-model", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for v1.5 dividend sustainability training, promotion, and scoring."""
    args = _build_arg_parser().parse_args(list(argv) if argv is not None else None)
    settings = load_dividend_safety_settings(args.env)

    output_payload: dict[str, Any] = {"action": args.action, "env": args.env}

    if args.action in {"train", "all"}:
        reader = build_dividend_feature_reader(settings, source=args.source)
        features_df = reader.load_features()
        mode: Literal["real_only", "real_plus_prior", "fixtures"] = (
            "fixtures" if isinstance(reader, FixtureDividendFeatureReader) else "real_only"
        )
        labeled_df = build_dividend_cut_labels(features_df, cut_threshold=args.cut_threshold)
        train_result = train_and_evaluate_dividend_model(
            labeled_df,
            hyperparams=LightGBMHyperparams(
                n_estimators=args.n_estimators,
                learning_rate=0.05,
                num_leaves=15,
                max_depth=4,
                min_child_samples=5,
            ),
            dataset_mode=mode,
            cut_threshold=args.cut_threshold,
        )
        logged = log_dividend_run_to_mlflow(
            train_result,
            features_df,
            settings=settings,
            env_mode=args.env,
            upload_bundle_s3=args.upload_bundle_s3,
        )
        output_payload["train"] = {
            "run_id": logged.run_id,
            "registered_version": logged.registered_model_version,
            "holdout_pr_auc": train_result.holdout_metrics.pr_auc,
            "holdout_roc_auc": train_result.holdout_metrics.roc_auc,
            "holdout_brier_score": train_result.holdout_metrics.brier_score,
            "dataset_mode": train_result.dataset_summary.dataset_mode,
        }

    if args.action in {"promote", "all"}:
        decision: PromotionDecision = promote_staging_to_production(
            settings=settings.to_dividend_training_settings(),
            policy=PromotionPolicy(
                min_pr_auc_improvement=args.min_improvement,
                allow_tie_on_better_brier=args.allow_tie_brier,
                force=args.force,
            ),
            dry_run=args.dry_run,
            publish_bundle_s3=args.publish_bundle_s3,
        )
        output_payload["promote"] = decision.model_dump()

    if args.action in {"score", "all"}:
        pg_url = settings.resolved_postgres_url()
        if args.env == "local":
            assert_local_postgres_url(pg_url)
        reader = build_dividend_feature_reader(settings, source=args.source)
        writer = PostgresDividendScoreWriter(pg_url)
        run_store = PostgresPipelineRunStore(pg_url)
        scorer = BatchDividendSafetyScorer(
            settings=settings,
            feature_reader=reader,
            score_writer=writer,
            run_store=run_store,
        )
        score_summary = scorer.run(
            model_source=args.model_source,
            bundle_path=args.bundle_path,
            allow_missing_model=args.allow_missing_model,
            write_predictions_s3=args.write_predictions_s3,
        )
        output_payload["score"] = score_summary.model_dump()

    logger.info("dividend_ml.cli_finished", **output_payload)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
