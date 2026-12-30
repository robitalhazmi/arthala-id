"""LightGBM financial distress training & MLflow tracking pipeline (Task 2.2).

Implements Section 6.2 & 6.3 of ``docs/Implementation_Plan.md`` and ``AGENTS.md`` §5.3:
- Trains a regularized ``lightgbm.LGBMClassifier`` strictly on leak-free Gold features
  (``MODEL_FEATURE_COLUMNS`` — explicitly excluding target-adjacent ``is_fca_monitoring``).
- Enforces strict chronological expanding-window cross-validation (``generate_time_cv_folds``)
  and out-of-time holdout evaluation (``build_time_based_splits``) with zero lookahead leakage.
- Handles IDX class imbalance via training-fold-only ``scale_pos_weight`` capping.
- Computes PR-AUC (primary), ROC-AUC, Brier score, and thresholded precision/recall/F1.
- Logs hyperparameters, dataset SHA-256 watermarks, fold & holdout metrics, feature
  importances, MLflow LightGBM model (with ``skops`` safe serialization and ``staging``
  Model Registry alias), and a slim ``model_bundle.joblib`` to MLflow + R2/B2/MinIO S3.
"""

from __future__ import annotations

import argparse
import io
import json
import math
import os
import tempfile
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal, Protocol

import boto3
import joblib
import lightgbm as lgb
import mlflow
import mlflow.lightgbm
import numpy as np
import pandas as pd
import sklearn
import structlog
from botocore.config import Config as BotoConfig
from dotenv import dotenv_values
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from sklearn.metrics import (
    average_precision_score,
    brier_score_loss,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)

from pipelines.ingestion.contracts import R2StorageSettings
from pipelines.ml.labels import (
    DEFAULT_HORIZON_DAYS,
    MODEL_FEATURE_COLUMNS,
    LabelBuilderSettings,
    LabelDatasetSummary,
    LabelInputBundle,
    assert_local_r2_endpoint,
    build_label_source_reader,
    build_labeled_training_dataset,
    build_time_based_splits,
    generate_time_cv_folds,
)

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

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


class TrainingSettings(BaseSettings):
    """Configuration for LightGBM training, MLflow tracking, and S3 artifact storage."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = Field(default="local", alias="APP_ENV")
    dbt_duckdb_path: str = Field(default="", alias="DBT_DUCKDB_PATH")
    mlflow_tracking_uri: str = Field(
        default="sqlite:///./mlruns/mlflow.db",
        alias="MLFLOW_TRACKING_URI",
    )
    mlflow_artifact_root: str = Field(
        default="s3://arthala-lakehouse/mlflow-artifacts",
        alias="MLFLOW_ARTIFACT_ROOT",
    )
    mlflow_s3_endpoint_url: str = Field(default="", alias="MLFLOW_S3_ENDPOINT_URL")
    mlflow_experiment_name: str = Field(
        default="arthala-distress-v1",
        alias="MLFLOW_EXPERIMENT_NAME",
    )
    mlflow_model_name: str = Field(
        default="arthala-distress-lgbm",
        alias="MLFLOW_MODEL_NAME",
    )
    r2_endpoint_url: str = Field(default="http://localhost:9000", alias="R2_ENDPOINT_URL")
    r2_access_key_id: str = Field(default="arthala", alias="R2_ACCESS_KEY_ID")
    r2_secret_access_key: str = Field(default="password", alias="R2_SECRET_ACCESS_KEY")
    r2_bucket: str = Field(default="arthala-lakehouse", alias="R2_BUCKET")
    r2_region: str = Field(default="auto", alias="R2_REGION")

    def resolved_s3_endpoint(self) -> str:
        """Return MLflow S3 endpoint URL, falling back to ``R2_ENDPOINT_URL``."""
        explicit = self.mlflow_s3_endpoint_url.strip()
        return explicit if explicit else self.r2_endpoint_url.strip()

    def to_r2_storage_settings(self) -> R2StorageSettings:
        """Build ``R2StorageSettings`` for Lakehouse reads and bundle uploads."""
        return R2StorageSettings(
            R2_ENDPOINT_URL=self.r2_endpoint_url,
            R2_ACCESS_KEY_ID=self.r2_access_key_id,
            R2_SECRET_ACCESS_KEY=self.r2_secret_access_key,
            R2_BUCKET=self.r2_bucket,
            R2_REGION=self.r2_region,
        )

    def to_label_builder_settings(self) -> LabelBuilderSettings:
        """Build ``LabelBuilderSettings`` sharing DuckDB & S3 configuration."""
        return LabelBuilderSettings(
            APP_ENV=self.app_env,
            DBT_DUCKDB_PATH=self.dbt_duckdb_path,
            R2_ENDPOINT_URL=self.r2_endpoint_url,
            R2_ACCESS_KEY_ID=self.r2_access_key_id,
            R2_SECRET_ACCESS_KEY=self.r2_secret_access_key,
            R2_BUCKET=self.r2_bucket,
            R2_REGION=self.r2_region,
        )


class LightGBMHyperparams(BaseModel):
    """Regularized LightGBM hyperparameters tailored for corporate distress tabular data."""

    objective: str = "binary"
    n_estimators: int = Field(default=150, ge=10, le=2000)
    learning_rate: float = Field(default=0.05, gt=0.0, le=0.5)
    num_leaves: int = Field(default=15, ge=2, le=127)
    max_depth: int = Field(default=4, ge=1, le=12)
    min_child_samples: int = Field(default=5, ge=1, le=200)
    subsample: float = Field(default=0.8, gt=0.1, le=1.0)
    subsample_freq: int = Field(default=1, ge=0, le=10)
    colsample_bytree: float = Field(default=0.8, gt=0.1, le=1.0)
    reg_alpha: float = Field(default=0.5, ge=0.0)
    reg_lambda: float = Field(default=1.0, ge=0.0)
    random_state: int = 42
    max_scale_pos_weight: float = Field(default=25.0, ge=1.0, le=100.0)


@dataclass(frozen=True, slots=True)
class EvaluationMetrics:
    """Binary distress classification and probability calibration metrics."""

    pr_auc: float
    roc_auc: float | None
    brier_score: float
    precision_at_50: float
    recall_at_50: float
    f1_at_50: float
    n_samples: int
    n_positives: int
    positive_rate: float


@dataclass(frozen=True, slots=True)
class FoldEvaluationResult:
    """Audit record for a single expanding-window time-series CV fold."""

    fold_index: int
    train_rows: int
    val_rows: int
    train_positives: int
    val_positives: int
    train_max_date: str
    val_min_date: str
    val_max_date: str
    scale_pos_weight: float
    metrics: EvaluationMetrics


@dataclass(frozen=True, slots=True)
class TrainingResult:
    """Complete output of time-based CV, holdout evaluation, and final model fitting."""

    model: lgb.LGBMClassifier
    feature_columns: tuple[str, ...]
    hyperparams: LightGBMHyperparams
    dataset_summary: LabelDatasetSummary
    fold_results: tuple[FoldEvaluationResult, ...]
    cv_pr_auc_mean: float
    cv_pr_auc_std: float
    cv_roc_auc_mean: float | None
    cv_brier_mean: float
    holdout_metrics: EvaluationMetrics
    holdout_train_max_date: str
    holdout_test_min_date: str
    feature_importances: dict[str, dict[str, float]]
    final_scale_pos_weight: float


@dataclass(frozen=True, slots=True)
class LoggedRunResult:
    """Identifiers and URIs produced after logging a training run to MLflow & S3."""

    run_id: str
    experiment_id: str
    model_version: str | None
    model_uri: str
    bundle_s3_uri: str | None
    training_result: TrainingResult


class S3PutProtocol(Protocol):
    """Minimal S3 client protocol for uploading inference bundles."""

    def put_object(
        self,
        *,
        Bucket: str,  # noqa: N803
        Key: str,  # noqa: N803
        Body: bytes,  # noqa: N803
        ContentType: str = ...,  # noqa: N803
    ) -> Any: ...


def validate_no_target_leakage_columns(feature_columns: Sequence[str]) -> tuple[str, ...]:
    """Raise ``ValueError`` if any forbidden target or FCA metadata column enters ``X``."""
    cols = tuple(feature_columns)
    leaked = sorted(set(cols) & FORBIDDEN_FEATURE_COLUMNS)
    if leaked:
        raise ValueError(f"Target leakage detected in feature_columns: {leaked}")
    if not cols:
        raise ValueError("feature_columns must not be empty")
    return cols


def prepare_feature_matrix(
    df: pd.DataFrame,
    feature_columns: Sequence[str] = MODEL_FEATURE_COLUMNS,
) -> pd.DataFrame:
    """Extract numeric float64 matrix for LightGBM, scrubbing ``±inf`` to ``NaN``."""
    cols = validate_no_target_leakage_columns(feature_columns)
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required feature columns: {missing}")

    matrix = df.loc[:, list(cols)].copy()
    for col in cols:
        series = matrix[col]
        if pd.api.types.is_bool_dtype(series):
            matrix[col] = series.astype(float)
        else:
            numeric = pd.to_numeric(series, errors="coerce").astype(float)
            matrix[col] = numeric.replace([np.inf, -np.inf], np.nan)
    return matrix


def compute_scale_pos_weight(
    y_train: Sequence[int] | np.ndarray[Any, Any],
    *,
    max_weight: float = 25.0,
) -> float:
    """Compute training-fold-only ``scale_pos_weight = n_neg / n_pos`` bounded in ``[1, max]``."""
    arr = np.asarray(y_train, dtype=int)
    n_pos = int(np.sum(arr == 1))
    n_neg = int(np.sum(arr == 0))
    if n_pos <= 0 or n_neg <= 0:
        return 1.0
    raw = n_neg / n_pos
    return round(max(1.0, min(max_weight, raw)), 4)


def compute_classification_metrics(
    y_true: Sequence[int] | np.ndarray[Any, Any],
    y_prob: Sequence[float] | np.ndarray[Any, Any],
    *,
    threshold: float = 0.50,
) -> EvaluationMetrics:
    """Compute PR-AUC, ROC-AUC, Brier score, and thresholded precision/recall/F1."""
    yt = np.asarray(y_true, dtype=int)
    yp = np.clip(np.asarray(y_prob, dtype=float), 0.0, 1.0)
    n_samples = len(yt)
    n_positives = int(np.sum(yt == 1))
    if n_samples == 0:
        raise ValueError("Cannot evaluate metrics on empty y_true")

    has_both_classes = 0 < n_positives < n_samples
    pr_auc = float(average_precision_score(yt, yp)) if n_positives > 0 else 0.0
    roc_auc = float(roc_auc_score(yt, yp)) if has_both_classes else None
    brier = float(brier_score_loss(yt, yp))

    y_pred = (yp >= threshold).astype(int)
    prec = float(precision_score(yt, y_pred, zero_division=0))
    rec = float(recall_score(yt, y_pred, zero_division=0))
    f1 = float(f1_score(yt, y_pred, zero_division=0))

    return EvaluationMetrics(
        pr_auc=round(pr_auc, 6),
        roc_auc=round(roc_auc, 6) if roc_auc is not None else None,
        brier_score=round(brier, 6),
        precision_at_50=round(prec, 6),
        recall_at_50=round(rec, 6),
        f1_at_50=round(f1, 6),
        n_samples=n_samples,
        n_positives=n_positives,
        positive_rate=round(n_positives / n_samples, 6),
    )


def _fit_lgbm_classifier(
    x_train: pd.DataFrame,
    y_train: np.ndarray[Any, Any],
    *,
    hyperparams: LightGBMHyperparams,
    scale_pos_weight: float,
) -> lgb.LGBMClassifier:
    """Instantiate and fit a deterministic regularized ``LGBMClassifier``."""
    adaptive_min_child = max(1, min(hyperparams.min_child_samples, max(1, len(x_train) // 4)))
    clf = lgb.LGBMClassifier(
        objective=hyperparams.objective,
        n_estimators=hyperparams.n_estimators,
        learning_rate=hyperparams.learning_rate,
        num_leaves=hyperparams.num_leaves,
        max_depth=hyperparams.max_depth,
        min_child_samples=adaptive_min_child,
        subsample=hyperparams.subsample,
        subsample_freq=hyperparams.subsample_freq,
        colsample_bytree=hyperparams.colsample_bytree,
        reg_alpha=hyperparams.reg_alpha,
        reg_lambda=hyperparams.reg_lambda,
        scale_pos_weight=scale_pos_weight,
        random_state=hyperparams.random_state,
        n_jobs=1,
        verbose=-1,
    )
    clf.fit(x_train, y_train)
    return clf


def _predict_positive_proba(
    model: lgb.LGBMClassifier,
    x_eval: pd.DataFrame,
) -> np.ndarray[Any, Any]:
    """Return probability of positive distress class ``y = 1`` safely even for 1-class folds."""
    proba = np.asarray(model.predict_proba(x_eval), dtype=float)
    if proba.ndim == 2 and proba.shape[1] >= 2:
        classes = list(getattr(model, "classes_", [0, 1]))
        pos_idx = classes.index(1) if 1 in classes else 1
        return proba[:, pos_idx]
    classes = list(getattr(model, "classes_", [0]))
    return (
        np.ones(len(x_eval), dtype=float) if classes == [1] else np.zeros(len(x_eval), dtype=float)
    )


def _extract_feature_importances(
    model: lgb.LGBMClassifier,
    feature_columns: Sequence[str],
) -> dict[str, dict[str, float]]:
    """Extract normalized gain and split importances sorted descending by gain."""
    booster = model.booster_
    gain_vals = np.asarray(booster.feature_importance(importance_type="gain"), dtype=float)
    split_vals = np.asarray(booster.feature_importance(importance_type="split"), dtype=float)
    gain_total = float(np.sum(gain_vals)) or 1.0

    rows = [
        (
            col,
            round(float(gain), 6),
            round(float(gain) / gain_total, 6),
            int(split),
        )
        for col, gain, split in zip(feature_columns, gain_vals, split_vals, strict=True)
    ]
    rows.sort(key=lambda item: item[1], reverse=True)
    return {
        col: {"gain": gain, "gain_share": share, "split_count": float(splits)}
        for col, gain, share, splits in rows
    }


def train_and_evaluate(
    labeled_df: pd.DataFrame,
    dataset_summary: LabelDatasetSummary,
    *,
    hyperparams: LightGBMHyperparams | None = None,
    feature_columns: Sequence[str] = MODEL_FEATURE_COLUMNS,
    n_cv_splits: int = 3,
    min_train_periods: int = 2,
) -> TrainingResult:
    """Execute zero-leakage time-based CV, holdout evaluation, and final model training."""
    hp = hyperparams or LightGBMHyperparams()
    cols = validate_no_target_leakage_columns(feature_columns)

    if labeled_df.empty:
        raise ValueError("Cannot train LightGBM model on an empty labeled dataset")
    if "label_distress" not in labeled_df.columns or "filing_date" not in labeled_df.columns:
        raise ValueError("labeled_df must contain 'label_distress' and 'filing_date'")

    work = labeled_df.copy()
    work["filing_date"] = pd.to_datetime(work["filing_date"])
    work = work.sort_values(
        by=["filing_date", "ticker", "fiscal_year", "fiscal_quarter"]
    ).reset_index(drop=True)

    total_pos = int(work["label_distress"].astype(int).sum())
    if total_pos == 0 or total_pos == len(work):
        raise ValueError(
            f"Training dataset must contain both positive and negative classes; "
            f"found positives={total_pos}, total={len(work)}"
        )

    # 1. Chronological holdout split: train+val strictly before untouched future test set.
    splits = build_time_based_splits(work, train_frac=0.60, val_frac=0.20)
    train_val_df = pd.concat([splits.train_df, splits.val_df], ignore_index=True)
    holdout_df = splits.test_df.reset_index(drop=True)

    train_val_max_dt = pd.Timestamp(train_val_df["filing_date"].max()).date()
    holdout_min_dt = pd.Timestamp(holdout_df["filing_date"].min()).date()
    if train_val_max_dt >= holdout_min_dt:
        raise ValueError(
            f"Temporal leakage detected between train_val ({train_val_max_dt}) "
            f"and holdout ({holdout_min_dt})"
        )

    # 2. Expanding-window time-based cross-validation over train_val_df.
    unique_tv_dates = int(train_val_df["filing_date"].dt.date.nunique())
    effective_splits = max(1, min(n_cv_splits, unique_tv_dates - min_train_periods))
    folds = generate_time_cv_folds(
        train_val_df,
        n_splits=effective_splits,
        min_train_periods=min_train_periods,
    )

    fold_results: list[FoldEvaluationResult] = []
    for fold in folds:
        if fold.train_max_date >= fold.val_min_date:
            raise ValueError(
                f"CV fold {fold.fold_index} temporal leakage: "
                f"{fold.train_max_date} >= {fold.val_min_date}"
            )
        x_tr = prepare_feature_matrix(fold.train_df, cols)
        y_tr = fold.train_df["label_distress"].astype(int).to_numpy()
        x_va = prepare_feature_matrix(fold.val_df, cols)
        y_va = fold.val_df["label_distress"].astype(int).to_numpy()

        spw = compute_scale_pos_weight(y_tr, max_weight=hp.max_scale_pos_weight)
        fold_model = _fit_lgbm_classifier(x_tr, y_tr, hyperparams=hp, scale_pos_weight=spw)
        va_prob = _predict_positive_proba(fold_model, x_va)
        va_metrics = compute_classification_metrics(y_va, va_prob)

        fold_results.append(
            FoldEvaluationResult(
                fold_index=fold.fold_index,
                train_rows=len(fold.train_df),
                val_rows=len(fold.val_df),
                train_positives=int(np.sum(y_tr == 1)),
                val_positives=int(np.sum(y_va == 1)),
                train_max_date=fold.train_max_date.isoformat(),
                val_min_date=fold.val_min_date.isoformat(),
                val_max_date=fold.val_max_date.isoformat(),
                scale_pos_weight=spw,
                metrics=va_metrics,
            )
        )

    cv_pr_vals = [fr.metrics.pr_auc for fr in fold_results]
    cv_roc_vals = [fr.metrics.roc_auc for fr in fold_results if fr.metrics.roc_auc is not None]
    cv_brier_vals = [fr.metrics.brier_score for fr in fold_results]

    cv_pr_mean = round(float(np.mean(cv_pr_vals)), 6)
    cv_pr_std = round(float(np.std(cv_pr_vals)), 6)
    cv_roc_mean = round(float(np.mean(cv_roc_vals)), 6) if cv_roc_vals else None
    cv_brier_mean = round(float(np.mean(cv_brier_vals)), 6)

    # 3. Out-of-time holdout evaluation.
    x_tv = prepare_feature_matrix(train_val_df, cols)
    y_tv = train_val_df["label_distress"].astype(int).to_numpy()
    x_ho = prepare_feature_matrix(holdout_df, cols)
    y_ho = holdout_df["label_distress"].astype(int).to_numpy()

    tv_spw = compute_scale_pos_weight(y_tv, max_weight=hp.max_scale_pos_weight)
    holdout_model = _fit_lgbm_classifier(x_tv, y_tv, hyperparams=hp, scale_pos_weight=tv_spw)
    ho_prob = _predict_positive_proba(holdout_model, x_ho)
    holdout_metrics = compute_classification_metrics(y_ho, ho_prob)

    # 4. Fit final artifact on full labeled dataset (with full-dataset training imbalance weight).
    x_full = prepare_feature_matrix(work, cols)
    y_full = work["label_distress"].astype(int).to_numpy()
    final_spw = compute_scale_pos_weight(y_full, max_weight=hp.max_scale_pos_weight)
    final_model = _fit_lgbm_classifier(x_full, y_full, hyperparams=hp, scale_pos_weight=final_spw)
    importances = _extract_feature_importances(final_model, cols)

    logger.info(
        "ml_train.evaluation_complete",
        folds=len(fold_results),
        cv_pr_auc_mean=cv_pr_mean,
        cv_roc_auc_mean=cv_roc_mean,
        cv_brier_mean=cv_brier_mean,
        holdout_pr_auc=holdout_metrics.pr_auc,
        holdout_roc_auc=holdout_metrics.roc_auc,
        holdout_brier_score=holdout_metrics.brier_score,
        final_scale_pos_weight=final_spw,
    )
    return TrainingResult(
        model=final_model,
        feature_columns=cols,
        hyperparams=hp,
        dataset_summary=dataset_summary,
        fold_results=tuple(fold_results),
        cv_pr_auc_mean=cv_pr_mean,
        cv_pr_auc_std=cv_pr_std,
        cv_roc_auc_mean=cv_roc_mean,
        cv_brier_mean=cv_brier_mean,
        holdout_metrics=holdout_metrics,
        holdout_train_max_date=train_val_max_dt.isoformat(),
        holdout_test_min_date=holdout_min_dt.isoformat(),
        feature_importances=importances,
        final_scale_pos_weight=final_spw,
    )


def build_inference_bundle_dict(
    result: TrainingResult,
    *,
    run_id: str,
    model_version: str,
) -> dict[str, Any]:
    """Build compact, self-contained inference payload for low-RAM FastAPI serving."""
    return {
        "model": result.model,
        "feature_columns": list(result.feature_columns),
        "model_version": model_version,
        "mlflow_run_id": run_id,
        "dataset_sha256": result.dataset_summary.dataset_sha256,
        "horizon_days": result.dataset_summary.horizon_days,
        "trained_at_utc": datetime.now(tz=UTC).isoformat(),
        "risk_thresholds": dict(DEFAULT_RISK_THRESHOLDS),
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


def configure_mlflow_s3_env(settings: TrainingSettings) -> None:
    """Populate AWS/MLflow S3v4 environment variables for Backblaze B2, R2, or MinIO."""
    if not settings.mlflow_artifact_root.startswith("s3://"):
        return
    os.environ["MLFLOW_S3_ENDPOINT_URL"] = settings.resolved_s3_endpoint()
    os.environ["AWS_ACCESS_KEY_ID"] = settings.r2_access_key_id
    os.environ["AWS_SECRET_ACCESS_KEY"] = settings.r2_secret_access_key
    os.environ["AWS_DEFAULT_REGION"] = settings.r2_region
    os.environ["AWS_S3_ADDRESSING_STYLE"] = "path"


def _ensure_sqlite_parent_dir(tracking_uri: str) -> None:
    """Create parent directory if ``tracking_uri`` targets a local SQLite database file."""
    prefix = "sqlite:///"
    if not tracking_uri.startswith(prefix):
        return
    raw_path = tracking_uri[len(prefix) :]
    if raw_path and raw_path != ":memory:":
        Path(raw_path).parent.mkdir(parents=True, exist_ok=True)


def _supports_model_registry(tracking_uri: str) -> bool:
    """Return ``True`` when the MLflow tracking URI supports Model Registry operations."""
    lowered = tracking_uri.lower()
    return lowered.startswith(("sqlite:", "postgresql", "mysql:", "http://", "https://"))


def upload_inference_bundle_s3(
    bundle: dict[str, Any],
    *,
    settings: R2StorageSettings,
    model_name: str,
    run_id: str,
    s3_client: S3PutProtocol | None = None,
) -> str:
    """Upload slim ``model_bundle.joblib`` + ``metadata.json`` to R2/B2/MinIO Lakehouse."""
    client = s3_client
    if client is None:
        boto_cfg = BotoConfig(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 3, "mode": "standard"},
        )
        client = boto3.client(
            "s3",
            endpoint_url=settings.r2_endpoint_url,
            aws_access_key_id=settings.r2_access_key_id,
            aws_secret_access_key=settings.r2_secret_access_key,
            region_name=settings.r2_region,
            config=boto_cfg,
        )

    buf = io.BytesIO()
    joblib.dump(bundle, buf, compress=3)
    bundle_bytes = buf.getvalue()

    prefix = f"mlflow-artifacts/bundles/{model_name}/{run_id}"
    bundle_key = f"{prefix}/model_bundle.joblib"
    client.put_object(
        Bucket=settings.r2_bucket,
        Key=bundle_key,
        Body=bundle_bytes,
        ContentType="application/octet-stream",
    )

    meta_payload = {k: v for k, v in bundle.items() if k != "model"}
    meta_key = f"{prefix}/metadata.json"
    client.put_object(
        Bucket=settings.r2_bucket,
        Key=meta_key,
        Body=json.dumps(meta_payload, indent=2).encode("utf-8"),
        ContentType="application/json",
    )

    uri = f"s3://{settings.r2_bucket}/{bundle_key}"
    logger.info(
        "ml_train.bundle_uploaded_s3",
        bucket=settings.r2_bucket,
        bundle_key=bundle_key,
        bytes_written=len(bundle_bytes),
    )
    return uri


def log_training_run_to_mlflow(
    result: TrainingResult,
    sample_features_df: pd.DataFrame,
    *,
    settings: TrainingSettings,
    env_mode: Literal["local", "prod"] = "local",
    upload_bundle_s3: bool = False,
    s3_client: S3PutProtocol | None = None,
) -> LoggedRunResult:
    """Log params, CV/holdout metrics, LightGBM model, and artifacts to MLflow (+ S3)."""
    configure_mlflow_s3_env(settings)
    _ensure_sqlite_parent_dir(settings.mlflow_tracking_uri)
    mlflow.set_tracking_uri(settings.mlflow_tracking_uri)

    client = MlflowClient(tracking_uri=settings.mlflow_tracking_uri)
    existing_exp = client.get_experiment_by_name(settings.mlflow_experiment_name)
    if existing_exp is None:
        experiment_id = client.create_experiment(
            name=settings.mlflow_experiment_name,
            artifact_location=settings.mlflow_artifact_root,
        )
    else:
        experiment_id = existing_exp.experiment_id

    register_enabled = _supports_model_registry(settings.mlflow_tracking_uri)
    registered_name = settings.mlflow_model_name if register_enabled else None

    x_sample = prepare_feature_matrix(sample_features_df.head(5), result.feature_columns)
    y_sample_prob = _predict_positive_proba(result.model, x_sample)
    signature = infer_signature(x_sample, y_sample_prob)
    pip_reqs = [
        f"lightgbm=={lgb.__version__}",
        f"scikit-learn=={sklearn.__version__}",
        "skops",
    ]

    with mlflow.start_run(
        experiment_id=experiment_id,
        run_name=f"lgbm-distress-{env_mode}-{datetime.now(tz=UTC).strftime('%Y%m%dT%H%M%SZ')}",
    ) as active_run:
        run_id = active_run.info.run_id
        mlflow.set_tags(
            {
                "product": "arthala-id",
                "author": "Robit Al Hazmi",
                "env": env_mode,
                "dataset_sha256": result.dataset_summary.dataset_sha256,
                "horizon_days": str(result.dataset_summary.horizon_days),
                "label_cutoff_date": result.dataset_summary.label_cutoff_date,
                "holdout_train_max_date": result.holdout_train_max_date,
                "holdout_test_min_date": result.holdout_test_min_date,
            }
        )

        params_to_log: dict[str, Any] = {
            **result.hyperparams.model_dump(),
            "final_scale_pos_weight": result.final_scale_pos_weight,
            "n_features": len(result.feature_columns),
            "n_cv_folds": len(result.fold_results),
            "rows_total": result.dataset_summary.rows_total,
            "positives_total": result.dataset_summary.positives_total,
            "horizon_days": result.dataset_summary.horizon_days,
        }
        mlflow.log_params(params_to_log)

        metrics_to_log: dict[str, float] = {
            "cv_pr_auc_mean": result.cv_pr_auc_mean,
            "cv_pr_auc_std": result.cv_pr_auc_std,
            "cv_brier_mean": result.cv_brier_mean,
            "holdout_pr_auc": result.holdout_metrics.pr_auc,
            "holdout_brier_score": result.holdout_metrics.brier_score,
            "holdout_precision_at_50": result.holdout_metrics.precision_at_50,
            "holdout_recall_at_50": result.holdout_metrics.recall_at_50,
            "holdout_f1_at_50": result.holdout_metrics.f1_at_50,
        }
        if result.cv_roc_auc_mean is not None:
            metrics_to_log["cv_roc_auc_mean"] = result.cv_roc_auc_mean
        if result.holdout_metrics.roc_auc is not None:
            metrics_to_log["holdout_roc_auc"] = result.holdout_metrics.roc_auc
        for fr in result.fold_results:
            metrics_to_log[f"cv_fold_{fr.fold_index}_pr_auc"] = fr.metrics.pr_auc
            metrics_to_log[f"cv_fold_{fr.fold_index}_brier"] = fr.metrics.brier_score
            if fr.metrics.roc_auc is not None:
                metrics_to_log[f"cv_fold_{fr.fold_index}_roc_auc"] = fr.metrics.roc_auc
        mlflow.log_metrics(metrics_to_log)

        model_info = mlflow.lightgbm.log_model(
            lgb_model=result.model,
            name="model",
            signature=signature,
            input_example=x_sample.iloc[:2],
            pip_requirements=pip_reqs,
            registered_model_name=registered_name,
        )

        registered_version: str | None = None
        if register_enabled and registered_name is not None:
            versions = client.search_model_versions(
                f"name='{registered_name}' and run_id='{run_id}'"
            )
            if versions:
                latest_v = max(versions, key=lambda mv: int(mv.version))
                registered_version = str(latest_v.version)
                client.set_registered_model_alias(
                    name=registered_name,
                    alias="staging",
                    version=registered_version,
                )

        version_label = (
            f"{settings.mlflow_model_name}-v{registered_version}"
            if registered_version is not None
            else f"{settings.mlflow_model_name}-{run_id[:8]}"
        )
        bundle = build_inference_bundle_dict(
            result,
            run_id=run_id,
            model_version=version_label,
        )

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_root = Path(tmp_dir)
            imp_path = tmp_root / "feature_importances.json"
            imp_path.write_text(
                json.dumps(result.feature_importances, indent=2),
                encoding="utf-8",
            )
            folds_path = tmp_root / "cv_fold_metrics.json"
            folds_path.write_text(
                json.dumps([asdict(fr) for fr in result.fold_results], indent=2),
                encoding="utf-8",
            )
            bundle_path = tmp_root / "model_bundle.joblib"
            joblib.dump(bundle, bundle_path, compress=3)

            mlflow.log_artifact(str(imp_path), artifact_path="diagnostics")
            mlflow.log_artifact(str(folds_path), artifact_path="diagnostics")
            mlflow.log_artifact(str(bundle_path), artifact_path="inference_bundle")

    bundle_s3_uri: str | None = None
    if upload_bundle_s3:
        bundle_s3_uri = upload_inference_bundle_s3(
            bundle,
            settings=settings.to_r2_storage_settings(),
            model_name=settings.mlflow_model_name,
            run_id=run_id,
            s3_client=s3_client,
        )

    logger.info(
        "ml_train.mlflow_logged",
        run_id=run_id,
        experiment_id=experiment_id,
        model_version=registered_version,
        model_uri=model_info.model_uri,
        bundle_s3_uri=bundle_s3_uri,
    )
    return LoggedRunResult(
        run_id=run_id,
        experiment_id=experiment_id,
        model_version=registered_version,
        model_uri=model_info.model_uri,
        bundle_s3_uri=bundle_s3_uri,
        training_result=result,
    )


def build_offline_training_dataset(
    *,
    horizon_days: int = DEFAULT_HORIZON_DAYS,
) -> tuple[pd.DataFrame, LabelDatasetSummary]:
    """Generate a deterministic 16-ticker x 11-quarter IDX panel for offline local/CI training.

    Includes Indonesian KBMI 4 banks (``BBCA``, ``BBRI``, ``BMRI``, ``BBNI``), healthy
    non-bank corporates, and multi-period distressed IDX archetypes (FCA/Notasi Khusus,
    PKPU/delisting notices, and >50% YoY earnings + negative OCF collapses across 2024-2026)
    routed through ``build_labeled_training_dataset`` and ``TrainingDatasetSchema``.
    """
    periods: tuple[tuple[int, int, str], ...] = (
        (2024, 1, "2024-04-28"),
        (2024, 2, "2024-07-29"),
        (2024, 3, "2024-10-28"),
        (2024, 4, "2025-03-25"),
        (2025, 1, "2025-04-28"),
        (2025, 2, "2025-07-29"),
        (2025, 3, "2025-10-28"),
        (2025, 4, "2026-03-25"),
        (2026, 1, "2026-04-28"),
        (2026, 2, "2026-07-29"),
        (2026, 3, "2026-10-28"),
    )

    issuers: tuple[tuple[str, str, str, bool, str], ...] = (
        ("BBCA", "Financials", "Banks", True, "healthy"),
        ("BBRI", "Financials", "Banks", True, "healthy"),
        ("BMRI", "Financials", "Banks", True, "healthy"),
        ("BBNI", "Financials", "Banks", True, "healthy"),
        ("ASII", "Industrials", "Multi-sector Holdings", False, "healthy"),
        ("TLKM", "Infrastructures", "Telecommunication", False, "healthy"),
        ("UNVR", "Consumer Non-Cyclicals", "Personal Care", False, "healthy"),
        ("ICBP", "Consumer Non-Cyclicals", "Processed Foods", False, "healthy"),
        ("KLBF", "Healthcare", "Pharmaceuticals", False, "healthy"),
        ("SMGR", "Basic Materials", "Construction Materials", False, "healthy"),
        ("INDF", "Consumer Non-Cyclicals", "Food Staples", False, "healthy"),
        ("GOTO", "Technology", "Digital Platforms", False, "mvs_neutral"),
        ("WSKT", "Infrastructures", "Heavy Constructions", False, "distress_late"),
        ("WIKA", "Infrastructures", "Heavy Constructions", False, "distress_mid"),
        ("SRIL", "Consumer Cyclicals", "Textiles", False, "distress_early"),
        ("GIAA", "Transportation", "Airlines", False, "distress_collapse"),
    )

    # Realistic Indonesian IDX healthy baselines spanning KBMI 4 banks, value conglomerates,
    # high-ROE consumer/telco blue chips, and zero-dividend growth tech (independent of list order).
    healthy_profiles: dict[str, dict[str, float]] = {
        "BBCA": {
            "altman_z": 6.4,
            "beneish_m": -2.55,
            "accruals": -0.008,
            "st_debt": 0.12,
            "roe": 21.0,
            "der": 4.8,
            "lev_ratio": 0.828,
            "rev_g": 8.5,
            "ni_g": 11.0,
            "eps": 465.0,
            "per": 20.0,
            "pbv": 4.2,
            "div_yield": 3.6,
        },
        "BBRI": {
            "altman_z": 5.8,
            "beneish_m": -2.42,
            "accruals": 0.012,
            "st_debt": 0.22,
            "roe": 18.8,
            "der": 5.9,
            "lev_ratio": 0.855,
            "rev_g": 7.2,
            "ni_g": 8.4,
            "eps": 420.0,
            "per": 11.0,
            "pbv": 2.1,
            "div_yield": 4.8,
        },
        "BMRI": {
            "altman_z": 5.6,
            "beneish_m": -2.35,
            "accruals": 0.020,
            "st_debt": 0.28,
            "roe": 20.5,
            "der": 7.7,
            "lev_ratio": 0.885,
            "rev_g": 9.1,
            "ni_g": 10.5,
            "eps": 645.0,
            "per": 9.5,
            "pbv": 2.0,
            "div_yield": 8.4,
        },
        "BBNI": {
            "altman_z": 5.5,
            "beneish_m": -2.40,
            "accruals": 0.015,
            "st_debt": 0.25,
            "roe": 12.8,
            "der": 7.6,
            "lev_ratio": 0.884,
            "rev_g": 5.4,
            "ni_g": 6.2,
            "eps": 565.0,
            "per": 8.7,
            "pbv": 1.1,
            "div_yield": 6.9,
        },
        "ASII": {
            "altman_z": 6.7,
            "beneish_m": -2.48,
            "accruals": -0.015,
            "st_debt": 0.95,
            "roe": 12.2,
            "der": 0.96,
            "lev_ratio": 0.490,
            "rev_g": 4.8,
            "ni_g": 5.1,
            "eps": 735.0,
            "per": 7.1,
            "pbv": 0.86,
            "div_yield": 7.6,
        },
        "TLKM": {
            "altman_z": 5.8,
            "beneish_m": -2.52,
            "accruals": -0.032,
            "st_debt": 0.65,
            "roe": 15.8,
            "der": 1.14,
            "lev_ratio": 0.533,
            "rev_g": 3.5,
            "ni_g": 2.4,
            "eps": 200.0,
            "per": 14.4,
            "pbv": 2.25,
            "div_yield": 7.8,
        },
        "UNVR": {
            "altman_z": 5.0,
            "beneish_m": -2.45,
            "accruals": -0.022,
            "st_debt": 0.85,
            "roe": 122.0,
            "der": 3.30,
            "lev_ratio": 0.767,
            "rev_g": 2.1,
            "ni_g": 3.0,
            "eps": 148.0,
            "per": 14.9,
            "pbv": 18.8,
            "div_yield": 7.9,
        },
        "ICBP": {
            "altman_z": 6.2,
            "beneish_m": -2.58,
            "accruals": -0.025,
            "st_debt": 0.45,
            "roe": 18.2,
            "der": 1.05,
            "lev_ratio": 0.512,
            "rev_g": 7.8,
            "ni_g": 9.4,
            "eps": 825.0,
            "per": 13.5,
            "pbv": 2.4,
            "div_yield": 3.2,
        },
        "KLBF": {
            "altman_z": 7.8,
            "beneish_m": -2.62,
            "accruals": -0.028,
            "st_debt": 0.18,
            "roe": 14.2,
            "der": 0.28,
            "lev_ratio": 0.219,
            "rev_g": 6.4,
            "ni_g": 7.1,
            "eps": 82.0,
            "per": 19.5,
            "pbv": 2.8,
            "div_yield": 2.5,
        },
        "SMGR": {
            "altman_z": 5.1,
            "beneish_m": -2.44,
            "accruals": -0.012,
            "st_debt": 0.72,
            "roe": 8.4,
            "der": 0.72,
            "lev_ratio": 0.419,
            "rev_g": 2.9,
            "ni_g": 3.2,
            "eps": 340.0,
            "per": 12.8,
            "pbv": 0.95,
            "div_yield": 3.8,
        },
        "INDF": {
            "altman_z": 5.9,
            "beneish_m": -2.50,
            "accruals": -0.018,
            "st_debt": 0.80,
            "roe": 13.5,
            "der": 0.92,
            "lev_ratio": 0.479,
            "rev_g": 6.0,
            "ni_g": 7.5,
            "eps": 910.0,
            "per": 7.8,
            "pbv": 1.05,
            "div_yield": 4.2,
        },
        "GOTO": {
            "altman_z": 5.4,
            "beneish_m": -2.46,
            "accruals": -0.005,
            "st_debt": 0.20,
            "roe": 6.2,
            "der": 0.35,
            "lev_ratio": 0.259,
            "rev_g": 12.0,
            "ni_g": 8.0,
            "eps": 18.0,
            "per": 26.0,
            "pbv": 1.5,
            "div_yield": 0.0,
        },
    }

    feat_rows: list[dict[str, Any]] = []
    fin_rows: list[dict[str, Any]] = []
    mon_rows: list[dict[str, Any]] = []
    disc_rows: list[dict[str, Any]] = []
    dim_rows: list[dict[str, Any]] = []

    for idx, (tkr, sector, sub_sector, is_bank, archetype) in enumerate(issuers):
        dim_rows.append(
            {
                "ticker": tkr,
                "is_active": archetype != "distress_early",
                "as_of_date": "2024-12-15" if archetype == "distress_early" else "2026-11-28",
            }
        )
        jitter = (idx % 5) * 0.08
        for p_idx, (fy, fq, f_iso) in enumerate(periods):
            distressed_now = (
                (archetype == "distress_early" and p_idx <= 4)
                or (archetype == "distress_mid" and 2 <= p_idx <= 7)
                or (archetype == "distress_late" and p_idx >= 5)
                or (archetype == "distress_collapse" and p_idx >= 3)
            )
            # Pre-distress lead-up quarters (within 365 days of an upcoming distress event)
            # exhibit realistic early-warning deterioration rather than identical healthy metrics.
            early_warning = not distressed_now and (
                (archetype == "distress_mid" and p_idx < 2)
                or (archetype == "distress_late" and p_idx < 5)
                or (archetype == "distress_collapse" and p_idx < 3)
            )
            # Mirror real yfinance partial-quarter history symmetrically across healthy and
            # distressed rows so NaN YoY growth is never mislearned as a class shortcut.
            missing_yoy = p_idx in {0, 1}
            solvency_mode = archetype in {"distress_late", "distress_collapse"}
            if distressed_now:
                altman_z = round(1.15 - 0.05 * (p_idx % 4) + jitter, 4)
                beneish_m = (
                    round(-2.35 + 0.12 * (p_idx % 3), 4)
                    if (solvency_mode and p_idx % 2 == 0)
                    else round(-1.10 + 0.12 * (p_idx % 3) + jitter, 4)
                )
                accruals = (
                    round(0.015 + 0.02 * (p_idx % 3), 6)
                    if (solvency_mode and p_idx % 2 == 0)
                    else round(0.12 + 0.02 * (p_idx % 3), 6)
                )
                st_debt = round(10.0 + 4.5 * (p_idx % 5), 4)
                roe = round(-22.5 - 4.0 * (p_idx % 4), 4)
                der = round(-6.5 if archetype == "distress_late" else 9.8 + jitter * 5.0, 4)
                lev_ratio = round(0.92 + 0.025 * (p_idx % 4), 6)
                eq_ratio = round(1.0 - lev_ratio, 6)
                rev_g: float | None = None if missing_yoy else round(-22.0 - 4.0 * (p_idx % 3), 4)
                ni_g: float | None = None if missing_yoy else round(-68.0 - 5.0 * (p_idx % 3), 4)
                eps = round(-45.0 - 12.0 * (p_idx % 4), 4)
                per_val = round(-4.5 - 0.4 * (p_idx % 3), 4)
                pbv_val = round(-1.8 if eq_ratio <= 0 else 0.45, 4)
                div_yield = 0.0
                div_streak = 0
                ni_idr = -2_500_000_000_000.0 if p_idx >= 4 else 400_000_000_000.0
                ocf_idr = -1_400_000_000_000.0
            elif early_warning:
                altman_z = round(2.15 - 0.12 * (p_idx % 4) + jitter * 0.5, 4)
                beneish_m = (
                    round(-2.30 + 0.10 * (p_idx % 3), 4)
                    if (solvency_mode and p_idx % 2 == 0)
                    else round(-1.55 + 0.08 * (p_idx % 3), 4)
                )
                accruals = (
                    round(0.025 + 0.015 * (p_idx % 3), 6)
                    if (solvency_mode and p_idx % 2 == 0)
                    else round(0.075 + 0.015 * (p_idx % 3), 6)
                )
                st_debt = round(3.4 + 0.8 * (p_idx % 4), 4)
                roe = round(-2.5 + 1.8 * (p_idx % 3), 4)
                der = round(5.2 + 0.6 * (p_idx % 4), 4)
                lev_ratio = round(0.84 + 0.015 * (p_idx % 3), 6)
                eq_ratio = round(1.0 - lev_ratio, 6)
                rev_g = None if missing_yoy else round(-11.5 - 2.0 * (p_idx % 3), 4)
                ni_g = None if missing_yoy else round(-42.0 - 4.0 * (p_idx % 3), 4)
                eps = round(-12.0 + 9.0 * (p_idx % 3), 4)
                per_val = round(-14.0 if eps <= 0 else 48.0, 4)
                pbv_val = round(0.55 + 0.05 * (p_idx % 3), 4)
                div_yield = 0.0
                div_streak = 0
                ni_idr = 400_000_000_000.0 if p_idx < 4 else -1_800_000_000_000.0
                ocf_idr = -850_000_000_000.0
            else:
                prof = healthy_profiles.get(tkr, healthy_profiles["SMGR"])
                drift = ((p_idx % 4) - 1.5) * 0.04
                altman_z = round(prof["altman_z"] + drift * 3.0 + 0.03 * p_idx, 4)
                beneish_m = round(prof["beneish_m"] + drift * 1.2, 4)
                accruals = round(prof["accruals"] + drift * 0.15, 6)
                st_debt = round(max(0.0, prof["st_debt"] + drift * 0.8), 4)
                roe = round(prof["roe"] * (1.0 + drift * 0.6), 4)
                der = round(max(0.1, prof["der"] * (1.0 + drift * 0.3)), 4)
                lev_ratio = round(min(0.90, max(0.15, prof["lev_ratio"] + drift * 0.1)), 6)
                eq_ratio = round(1.0 - lev_ratio, 6)
                rev_g = None if missing_yoy else round(prof["rev_g"] + drift * 25.0, 4)
                ni_g = None if missing_yoy else round(prof["ni_g"] + drift * 30.0, 4)
                eps = round(prof["eps"] * (1.0 + 0.02 * p_idx), 4)
                per_val = round(prof["per"] * (1.0 + drift * 0.8), 4)
                pbv_val = round(prof["pbv"] * (1.0 + drift * 0.6), 4)
                div_yield = round(prof["div_yield"], 4)
                div_streak = 0 if archetype == "mvs_neutral" else 3
                ni_idr = 22_000_000_000_000.0 * (1.0 + 0.06 * (fy - 2024))
                ocf_idr = 26_000_000_000_000.0 * (1.0 + 0.06 * (fy - 2024))

            feat_rows.append(
                {
                    "feature_key": f"{tkr}_{fy}_Q{fq}",
                    "ticker": tkr,
                    "sector": sector,
                    "sub_sector": sub_sector,
                    "is_banking_sector": is_bank,
                    "is_fca_monitoring": distressed_now,
                    "fiscal_year": fy,
                    "fiscal_quarter": fq,
                    "filing_date": f_iso,
                    "as_of_date": f_iso,
                    "annualized_eps": eps,
                    "per_ttm": per_val,
                    "pbv": pbv_val,
                    "roe_pct": roe,
                    "der": der,
                    "leverage_assets_ratio": lev_ratio,
                    "equity_to_assets_ratio": eq_ratio,
                    "rev_growth_yoy_pct": rev_g,
                    "net_inc_growth_yoy_pct": ni_g,
                    "dividend_yield_pct": div_yield,
                    "dividend_streak_3y": div_streak,
                    "accruals_ratio": accruals,
                    "altman_z_score": altman_z,
                    "beneish_m_score": beneish_m,
                    "short_term_debt_pressure": st_debt,
                }
            )
            fin_rows.append(
                {
                    "ticker": tkr,
                    "fiscal_year": fy,
                    "fiscal_quarter": fq,
                    "filing_date": f_iso,
                    "net_income_idr": ni_idr,
                    "operating_cf_idr": ocf_idr,
                }
            )

    # Compute genuine within-(fiscal_year, fiscal_quarter, sector) cume_dist() percentiles,
    # matching `feat_distress_anomaly.sql` (including single-ticker sectors where cume_dist=100).
    feat_df = pd.DataFrame(feat_rows)
    sector_group = ["fiscal_year", "fiscal_quarter", "sector"]
    for src_col, dst_col in (
        ("altman_z_score", "altman_z_sector_pct"),
        ("roe_pct", "roe_sector_pct"),
        ("leverage_assets_ratio", "der_sector_pct"),
        ("accruals_ratio", "accruals_sector_pct"),
        ("beneish_m_score", "beneish_m_sector_pct"),
    ):
        feat_df[dst_col] = (
            feat_df.groupby(sector_group)[src_col].rank(method="max", pct=True).mul(100.0).round(2)
        )

    # Causal monitoring & disclosure distress events across 2024, 2025, and 2026
    mon_rows.extend(
        [
            {
                "ticker": "GOTO",
                "as_of_date": "2025-06-15",
                "listing_board": "Main",
                "special_notations": '["I"]',
                "is_fca_monitoring": False,
            },
            {
                "ticker": "SRIL",
                "as_of_date": "2024-11-15",
                "listing_board": "Watchlist",
                "special_notations": '["B", "E", "X"]',
                "is_fca_monitoring": True,
            },
            {
                "ticker": "WIKA",
                "as_of_date": "2025-09-20",
                "listing_board": "Watchlist",
                "special_notations": '["L", "M", "X"]',
                "is_fca_monitoring": True,
            },
            {
                "ticker": "WSKT",
                "as_of_date": "2026-11-28",
                "listing_board": "Watchlist",
                "special_notations": '["E", "L", "X"]',
                "is_fca_monitoring": True,
            },
        ]
    )
    disc_rows.extend(
        [
            {
                "disclosure_id": "IDX-20241201-SRIL",
                "ticker": "SRIL",
                "published_at": "2024-12-01T16:00:00+07:00",
                "title": "Pengumuman Putusan Pailit dan Potensi Delisting SRIL",
                "category": "SPECIAL_MONITORING",
            },
            {
                "disclosure_id": "IDX-20250910-WIKA",
                "ticker": "WIKA",
                "published_at": "2025-09-10T16:00:00+07:00",
                "title": "Informasi Permohonan PKPU dan Gagal Bayar Obligasi WIKA",
                "category": "SPECIAL_MONITORING",
            },
            {
                "disclosure_id": "IDX-20261128-WSKT",
                "ticker": "WSKT",
                "published_at": "2026-11-28T17:15:00+07:00",
                "title": "Informasi Permohonan PKPU dan Restrukturisasi Utang WSKT",
                "category": "SPECIAL_MONITORING",
            },
        ]
    )

    bundle = LabelInputBundle(
        features_df=feat_df,
        financials_df=pd.DataFrame(fin_rows),
        special_monitoring_df=pd.DataFrame(mon_rows),
        disclosures_df=pd.DataFrame(disc_rows),
        dim_tickers_df=pd.DataFrame(dim_rows),
    )
    return build_labeled_training_dataset(
        bundle,
        horizon_days=horizon_days,
        label_cutoff_date=date(2026, 11, 28),
    )


def load_training_settings(env_mode: Literal["local", "prod"]) -> TrainingSettings:
    """Load settings for ``local`` (``.env``) or ``prod`` (``.env.local`` + ``.env.prod``)."""
    if env_mode == "prod":
        overrides: dict[str, Any] = {}
        for candidate in (Path(".env.local"), Path(".env.prod")):
            if candidate.exists():
                for key, val in dotenv_values(candidate).items():
                    if val is not None and val != "":
                        overrides[key] = val
        if overrides:
            return TrainingSettings.model_validate(overrides)
    return TrainingSettings()


def _has_sufficient_cv_class_balance(labeled_df: pd.DataFrame) -> bool:
    """Return ``True`` when chronological train/val and holdout sets both hold positives."""
    if labeled_df.empty or int(labeled_df["label_distress"].sum()) < 2:
        return False
    try:
        splits = build_time_based_splits(labeled_df, train_frac=0.60, val_frac=0.20)
    except ValueError:
        return False
    tv_pos = int(splits.train_df["label_distress"].sum()) + int(
        splits.val_df["label_distress"].sum()
    )
    ho_pos = int(splits.test_df["label_distress"].sum())
    return tv_pos > 0 and ho_pos > 0 and math.isfinite(float(tv_pos))


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for ``python -m pipelines.ml.train``."""
    parser = argparse.ArgumentParser(
        description="Train LightGBM financial distress model and log metrics/artifacts to MLflow."
    )
    parser.add_argument(
        "--env",
        choices=("local", "prod"),
        default="local",
        help="Target environment ('local' enforces localhost S3 guardrails).",
    )
    parser.add_argument(
        "--source",
        choices=("auto", "duckdb", "s3", "fixtures"),
        default="auto",
        help="Training data source ('fixtures' uses deterministic multi-year offline IDX panel).",
    )
    parser.add_argument(
        "--horizon-days",
        type=int,
        default=DEFAULT_HORIZON_DAYS,
        help="Forward label horizon in days (default: 365).",
    )
    parser.add_argument(
        "--n-estimators",
        type=int,
        default=150,
        help="LightGBM boosting rounds (default: 150).",
    )
    parser.add_argument(
        "--upload-bundle-s3",
        action="store_true",
        help="Upload compact model_bundle.joblib + metadata.json to S3/B2/R2.",
    )
    args = parser.parse_args(argv)

    env_mode: Literal["local", "prod"] = args.env
    source_mode: Literal["auto", "duckdb", "s3", "fixtures"] = args.source
    settings = load_training_settings(env_mode)
    if env_mode == "local":
        assert_local_r2_endpoint(settings.r2_endpoint_url)

    if source_mode == "fixtures":
        labeled_df, summary = build_offline_training_dataset(horizon_days=int(args.horizon_days))
    else:
        resolved_source: Literal["auto", "duckdb", "s3"] = source_mode
        try:
            reader = build_label_source_reader(
                settings.to_label_builder_settings(),
                env_mode=env_mode,
                source_mode=resolved_source,
            )
            bundle = reader.load_label_inputs()
            labeled_df, summary = build_labeled_training_dataset(
                bundle,
                horizon_days=int(args.horizon_days),
            )
            if (env_mode == "local" or source_mode == "auto") and not (
                _has_sufficient_cv_class_balance(labeled_df)
            ):
                logger.warning(
                    "ml_train.insufficient_positives_using_offline_panel",
                    env=env_mode,
                    source=source_mode,
                    rows_total=summary.rows_total,
                    positives_total=summary.positives_total,
                )
                labeled_df, summary = build_offline_training_dataset(
                    horizon_days=int(args.horizon_days)
                )
        except Exception as exc:
            if env_mode == "prod":
                raise
            logger.warning(
                "ml_train.local_source_unavailable_using_fixtures",
                error=str(exc),
            )
            labeled_df, summary = build_offline_training_dataset(
                horizon_days=int(args.horizon_days)
            )

    # In local offline runs when MLFLOW_ARTIFACT_ROOT points at unreachable S3, fall back to
    # local filesystem artifact store so `just ml-train` works offline cleanly.
    if (
        env_mode == "local"
        and settings.mlflow_artifact_root.startswith("s3://")
        and not args.upload_bundle_s3
    ):
        local_art = (Path("mlartifacts").resolve()).as_uri()
        settings = settings.model_copy(update={"mlflow_artifact_root": local_art})

    hp = LightGBMHyperparams(n_estimators=int(args.n_estimators))
    train_result = train_and_evaluate(labeled_df, summary, hyperparams=hp)
    log_training_run_to_mlflow(
        train_result,
        labeled_df,
        settings=settings,
        env_mode=env_mode,
        upload_bundle_s3=bool(args.upload_bundle_s3 or env_mode == "prod"),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
