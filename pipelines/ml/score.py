"""Daily batch LightGBM + bilingual SHAP scorer for ``mart_screener_latest`` (Task 2.4).

Implements Section 6.2 & 6.3 of ``docs/Implementation_Plan.md`` and ``AGENTS.md`` §5.3:
- Loads the active ``@production`` LightGBM distress model bundle from MLflow Model Registry,
  the S3/B2/R2 Lakehouse production pointer, or a local ``model_bundle.joblib`` artifact.
- Reads the latest quarterly Gold features per IDX ticker from DuckDB (``feat_distress_anomaly``)
  or S3 Parquet partitions (with deterministic offline fixture support for local dev).
- Computes distress probabilities, traffic-light risk tiers (``SAFE`` / ``WATCH`` / ``HIGH_RISK``),
  and synchronized bilingual Top-3 SHAP explanations (``shap_top3_en``, ``shap_top3_id``) via
  ``BilingualShapExplainer``.
- Executes PgBouncer-safe, idempotent targeted ``UPDATE`` statements against Neon / local Postgres
  ``mart_screener_latest`` (preserving live EOD market prices & ratios synced by ``sync_neon.py``)
  and records execution watermarks in ``pipeline_runs``.
"""

from __future__ import annotations

import argparse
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
import pandas as pd
import psycopg
import structlog
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
from dotenv import dotenv_values
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient
from prometheus_client import Counter
from pydantic import BaseModel, Field

from pipelines.ingestion.contracts import R2StorageSettings
from pipelines.ingestion.market_collector import normalize_idx_ticker
from pipelines.ingestion.runner import PipelineRunStoreProtocol, PostgresPipelineRunStore
from pipelines.ingestion.sync_neon import assert_local_postgres_url
from pipelines.ml.explain import BilingualShapExplainer
from pipelines.ml.labels import (
    MODEL_FEATURE_COLUMNS,
    assert_local_r2_endpoint,
    resolve_duckdb_path,
)
from pipelines.ml.promote import PRODUCTION_ALIAS, build_production_bundle_keys
from pipelines.ml.train import (
    DEFAULT_RISK_THRESHOLDS,
    TrainingSettings,
    _ensure_sqlite_parent_dir,
    _supports_model_registry,
    build_offline_training_dataset,
    configure_mlflow_s3_env,
    validate_no_target_leakage_columns,
)

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

PIPELINE_NAME_BATCH_SCORE = "ml_batch_score"
MAX_MODEL_VERSION_LENGTH = 50
VALID_RISK_TIERS: frozenset[str] = frozenset({"SAFE", "WATCH", "HIGH_RISK"})

ML_BATCH_SCORE_ROWS_TOTAL = Counter(
    "ml_batch_score_rows_total",
    "Total IDX ticker rows scored by the daily LightGBM + SHAP batch scorer",
    labelnames=("risk_tier",),
)


class ProductionModelNotFoundError(FileNotFoundError):
    """Raised when no promoted ``@production`` distress model can be found."""


class BatchScoringSettings(TrainingSettings):
    """Configuration for production model loading, Gold feature reads, and Neon score updates."""

    database_url: str = Field(
        default="postgresql://arthala:password@localhost:5432/arthala",
        alias="DATABASE_URL",
    )
    database_url_unpooled: str = Field(default="", alias="DATABASE_URL_UNPOOLED")

    def resolved_postgres_url(self) -> str:
        """Prefer direct/unpooled Neon connection for batch writes when available."""
        direct = self.database_url_unpooled.strip()
        return direct if direct else self.database_url.strip()


@dataclass(frozen=True, slots=True)
class LoadedProductionModel:
    """Validated active production LightGBM model + feature contract metadata."""

    model: lgb.LGBMClassifier | lgb.Booster
    feature_columns: tuple[str, ...]
    risk_thresholds: dict[str, float]
    model_version: str
    run_id: str | None
    source: Literal["mlflow", "s3", "local_bundle"]


class BatchScoreSummary(BaseModel):
    """Structured audit summary returned by ``BatchDistressScorer.run``."""

    run_id: str
    status: Literal["SUCCESS", "SKIPPED", "FAILED"]
    model_version: str | None = None
    model_source: str | None = None
    tickers_scored: int = 0
    rows_updated: int = 0
    tier_counts: dict[str, int] = Field(
        default_factory=lambda: {"SAFE": 0, "WATCH": 0, "HIGH_RISK": 0}
    )
    watermark_value: str | None = None
    predictions_s3_uri: str | None = None


class S3ObjectClientProtocol(Protocol):
    """Minimal S3 client protocol for reading features/bundles and archiving predictions."""

    def list_objects_v2(self, *, Bucket: str, Prefix: str) -> dict[str, Any]: ...  # noqa: N803

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]: ...  # noqa: N803

    def put_object(
        self,
        *,
        Bucket: str,  # noqa: N803
        Key: str,  # noqa: N803
        Body: bytes,  # noqa: N803
        ContentType: str = ...,  # noqa: N803
    ) -> Any: ...


class FeatureSourceReaderProtocol(Protocol):
    """Protocol for reading Gold ``feat_distress_anomaly`` features."""

    def load_features(self) -> pd.DataFrame: ...


class MlScoreWriterProtocol(Protocol):
    """Protocol for updating ML scoring columns in ``mart_screener_latest``."""

    def update_screener_ml_scores(self, rows: Sequence[tuple[Any, ...]]) -> int: ...


SQL_UPDATE_MART_SCREENER_ML_SCORES = """
UPDATE mart_screener_latest
SET
    distress_prob = %s,
    risk_tier = %s,
    shap_top3_en = %s::jsonb,
    shap_top3_id = %s::jsonb,
    model_version = %s,
    updated_at = NOW()
WHERE ticker = %s;
"""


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


def _clamp_model_version(raw_version: str) -> str:
    cleaned = raw_version.strip() or "arthala-distress-prod"
    return cleaned[:MAX_MODEL_VERSION_LENGTH]


def _parse_bundle_dict(
    raw: Any,
    *,
    default_model_name: str,
    source: Literal["mlflow", "s3", "local_bundle"],
    fallback_version: str | None = None,
    fallback_run_id: str | None = None,
) -> LoadedProductionModel:
    if not isinstance(raw, Mapping) or "model" not in raw:
        raise ValueError("Invalid model bundle payload: expected mapping containing 'model'")

    model_obj = raw["model"]
    if not isinstance(model_obj, (lgb.LGBMClassifier, lgb.Booster)):
        raise TypeError(
            f"Unsupported model type in bundle: {type(model_obj).__name__} "
            "(expected LGBMClassifier or lgb.Booster)"
        )

    raw_features = raw.get("feature_columns", MODEL_FEATURE_COLUMNS)
    feature_columns = validate_no_target_leakage_columns(raw_features)

    thresholds = dict(DEFAULT_RISK_THRESHOLDS)
    raw_thresholds = raw.get("risk_thresholds")
    if isinstance(raw_thresholds, Mapping):
        for key in ("watch", "high_risk"):
            if key in raw_thresholds:
                thresholds[key] = float(raw_thresholds[key])

    version_str = _clamp_model_version(
        str(raw.get("model_version") or fallback_version or f"{default_model_name}-prod")
    )
    run_id_val = raw.get("run_id") or fallback_run_id
    run_id_str = str(run_id_val) if run_id_val is not None else None

    return LoadedProductionModel(
        model=model_obj,
        feature_columns=feature_columns,
        risk_thresholds=thresholds,
        model_version=version_str,
        run_id=run_id_str,
        source=source,
    )


def _load_model_from_mlflow(settings: TrainingSettings) -> LoadedProductionModel:
    if not _supports_model_registry(settings.mlflow_tracking_uri):
        raise ProductionModelNotFoundError(
            f"MLflow tracking URI does not support Model Registry: {settings.mlflow_tracking_uri}"
        )

    configure_mlflow_s3_env(settings)
    _ensure_sqlite_parent_dir(settings.mlflow_tracking_uri)
    mlflow.set_tracking_uri(settings.mlflow_tracking_uri)
    client = MlflowClient(tracking_uri=settings.mlflow_tracking_uri)

    model_name = settings.mlflow_model_name
    try:
        mv = client.get_model_version_by_alias(name=model_name, alias=PRODUCTION_ALIAS)
    except MlflowException as exc:
        err_code = str(getattr(exc, "error_code", ""))
        msg = str(exc).lower()
        if "RESOURCE_DOES_NOT_EXIST" in err_code or "not found" in msg or "does not exist" in msg:
            raise ProductionModelNotFoundError(
                f"No @{PRODUCTION_ALIAS} alias found in MLflow Registry for '{model_name}'"
            ) from exc
        raise

    version_str = str(mv.version)
    run_id = str(mv.run_id or "").strip() or None
    fallback_label = f"{model_name}-v{version_str}"

    if run_id is not None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            try:
                bundle_file = client.download_artifacts(
                    run_id=run_id,
                    path="inference_bundle/model_bundle.joblib",
                    dst_path=tmp_dir,
                )
                loaded = joblib.load(bundle_file)
                return _parse_bundle_dict(
                    loaded,
                    default_model_name=model_name,
                    source="mlflow",
                    fallback_version=fallback_label,
                    fallback_run_id=run_id,
                )
            except Exception as exc:
                logger.debug(
                    "ml_score.mlflow_bundle_artifact_fallback",
                    run_id=run_id,
                    error=str(exc),
                )

    model = mlflow.lightgbm.load_model(f"models:/{model_name}@{PRODUCTION_ALIAS}")
    return LoadedProductionModel(
        model=model,
        feature_columns=validate_no_target_leakage_columns(MODEL_FEATURE_COLUMNS),
        risk_thresholds=dict(DEFAULT_RISK_THRESHOLDS),
        model_version=_clamp_model_version(fallback_label),
        run_id=run_id,
        source="mlflow",
    )


def _load_model_from_s3(
    settings: TrainingSettings,
    *,
    s3_client: S3ObjectClientProtocol | None = None,
) -> LoadedProductionModel:
    r2_cfg = settings.to_r2_storage_settings()
    client = s3_client or _make_s3_client(r2_cfg)
    bundle_key, _meta_key = build_production_bundle_keys(settings.mlflow_model_name)
    try:
        obj = client.get_object(Bucket=r2_cfg.r2_bucket, Key=bundle_key)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in {"NoSuchKey", "NoSuchBucket", "404"}:
            raise ProductionModelNotFoundError(
                f"Production model bundle not found at s3://{r2_cfg.r2_bucket}/{bundle_key}"
            ) from exc
        raise
    except FileNotFoundError as exc:
        raise ProductionModelNotFoundError(
            f"Production model bundle not found at s3://{r2_cfg.r2_bucket}/{bundle_key}"
        ) from exc

    raw_bytes: bytes = obj["Body"].read()
    loaded = joblib.load(io.BytesIO(raw_bytes))
    return _parse_bundle_dict(
        loaded,
        default_model_name=settings.mlflow_model_name,
        source="s3",
    )


def _load_model_from_local_bundle(
    bundle_path: Path,
    *,
    model_name: str,
) -> LoadedProductionModel:
    if not bundle_path.exists():
        raise ProductionModelNotFoundError(f"Local model bundle not found: {bundle_path}")
    loaded = joblib.load(bundle_path)
    return _parse_bundle_dict(
        loaded,
        default_model_name=model_name,
        source="local_bundle",
    )


def load_production_model(
    settings: TrainingSettings,
    *,
    model_source: Literal["auto", "mlflow", "s3", "local"] = "auto",
    bundle_path: Path | None = None,
    s3_client: S3ObjectClientProtocol | None = None,
) -> LoadedProductionModel:
    """Resolve and load the active ``@production`` LightGBM distress model bundle."""
    if model_source == "local":
        if bundle_path is None:
            raise ValueError("'bundle_path' is required when model_source='local'")
        return _load_model_from_local_bundle(bundle_path, model_name=settings.mlflow_model_name)

    if model_source == "mlflow":
        return _load_model_from_mlflow(settings)

    if model_source == "s3":
        return _load_model_from_s3(settings, s3_client=s3_client)

    # Auto-resolution order: explicit local bundle -> MLflow @production -> S3 production pointer.
    if bundle_path is not None and bundle_path.exists():
        return _load_model_from_local_bundle(bundle_path, model_name=settings.mlflow_model_name)

    mlflow_err: Exception | None = None
    try:
        return _load_model_from_mlflow(settings)
    except ProductionModelNotFoundError as exc:
        mlflow_err = exc
    except Exception as exc:
        mlflow_err = exc
        logger.warning("ml_score.mlflow_load_failed_trying_s3", error=str(exc))

    try:
        return _load_model_from_s3(settings, s3_client=s3_client)
    except ProductionModelNotFoundError as s3_exc:
        raise ProductionModelNotFoundError(
            f"No production model available from MLflow ({mlflow_err}) or S3 ({s3_exc})"
        ) from s3_exc


def _quarter_close_next_day(fiscal_year: int, fiscal_quarter: int) -> date:
    """Return the earliest valid filing date after ``(fiscal_year, fiscal_quarter)`` closes."""
    if fiscal_quarter >= 4:
        return date(fiscal_year + 1, 1, 1)
    return date(fiscal_year, fiscal_quarter * 3 + 1, 1)


def select_latest_features_per_ticker(
    features_df: pd.DataFrame,
    *,
    as_of_date: date | None = None,
) -> pd.DataFrame:
    """Deduplicate Gold ``feat_distress_anomaly`` to the single latest valid quarter per ticker.

    Drops premature filings dated before the fiscal quarter closes (e.g. a stale synthetic
    ``2026-Q4`` row dated ``2026-12-28``) and, when ``as_of_date`` is supplied, filters
    ``filing_date <= as_of_date`` to stay point-in-time consistent with ``mart_screener_snapshot``.
    """
    if features_df.empty:
        return features_df.copy()

    df = features_df.copy()
    if "ticker" not in df.columns:
        raise ValueError("Feature frame must contain a 'ticker' column")

    df["ticker"] = df["ticker"].map(lambda v: normalize_idx_ticker(str(v)) if pd.notna(v) else "")
    df = df[df["ticker"] != ""].copy()
    if df.empty:
        return df

    if "filing_date" in df.columns:
        parsed_fdt = pd.to_datetime(df["filing_date"], errors="coerce")
        valid_mask = pd.Series(True, index=df.index, dtype=bool)
        if {"fiscal_year", "fiscal_quarter"}.issubset(df.columns):
            fy_vals = pd.to_numeric(df["fiscal_year"], errors="coerce")
            fq_vals = pd.to_numeric(df["fiscal_quarter"], errors="coerce")
            for idx_val in df.index:
                fdt_ts = parsed_fdt.loc[idx_val]
                fy_raw = fy_vals.loc[idx_val]
                fq_raw = fq_vals.loc[idx_val]
                if pd.notna(fdt_ts) and pd.notna(fy_raw) and pd.notna(fq_raw):
                    fq_int = int(fq_raw)
                    if fq_int in {1, 2, 3, 4}:
                        min_filing = _quarter_close_next_day(int(fy_raw), fq_int)
                        if pd.Timestamp(fdt_ts).date() < min_filing:
                            valid_mask.loc[idx_val] = False
        if as_of_date is not None:
            valid_mask = valid_mask & (parsed_fdt.isna() | (parsed_fdt.dt.date <= as_of_date))
        df = df[valid_mask].copy()
        if df.empty:
            return df

    sort_cols: list[str] = ["ticker"]
    for col in ("fiscal_year", "fiscal_quarter"):
        if col in df.columns:
            df[f"_sort_{col}"] = pd.to_numeric(df[col], errors="coerce").fillna(-1)
            sort_cols.append(f"_sort_{col}")
    for col in ("filing_date", "as_of_date"):
        if col in df.columns:
            df[f"_sort_{col}"] = pd.to_datetime(df[col], errors="coerce")
            sort_cols.append(f"_sort_{col}")

    latest = (
        df.sort_values(by=sort_cols, ascending=True, na_position="first")
        .drop_duplicates(subset=["ticker"], keep="last")
        .drop(columns=[c for c in df.columns if c.startswith("_sort_")])
        .sort_values(by="ticker")
        .reset_index(drop=True)
    )
    return latest


class DuckDBFeatureReader:
    """Reads Gold ``feat_distress_anomaly`` directly from a dbt-duckdb catalog."""

    def __init__(self, duckdb_path: Path) -> None:
        self._duckdb_path = duckdb_path

    def load_features(self) -> pd.DataFrame:
        if not self._duckdb_path.exists():
            raise FileNotFoundError(f"DuckDB catalog not found at {self._duckdb_path}")
        with duckdb.connect(str(self._duckdb_path), read_only=True) as con:
            return con.execute("SELECT * FROM feat_distress_anomaly").df()


class S3FeatureReader:
    """Reads Gold ``feat_distress_anomaly`` Parquet partitions from S3/B2/R2/MinIO."""

    def __init__(
        self,
        settings: R2StorageSettings | None = None,
        s3_client: S3ObjectClientProtocol | None = None,
    ) -> None:
        self._settings = settings or R2StorageSettings()
        self._s3_client = s3_client

    def _get_client(self) -> S3ObjectClientProtocol:
        if self._s3_client is None:
            self._s3_client = _make_s3_client(self._settings)
        return self._s3_client

    def _list_parquet_keys(self, prefix: str) -> list[str]:
        try:
            resp = self._get_client().list_objects_v2(
                Bucket=self._settings.r2_bucket,
                Prefix=prefix,
            )
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in {"NoSuchBucket", "NoSuchKey", "404"}:
                return []
            raise
        contents = resp.get("Contents", [])
        return sorted(
            str(item["Key"])
            for item in contents
            if isinstance(item, dict) and str(item.get("Key", "")).endswith(".parquet")
        )

    def load_features(self) -> pd.DataFrame:
        prefix = "gold/feat_distress_anomaly/"
        keys = self._list_parquet_keys(prefix)
        if not keys:
            raise FileNotFoundError(
                f"No feature Parquet partitions found at s3://{self._settings.r2_bucket}/{prefix}"
            )
        frames: list[pd.DataFrame] = []
        client = self._get_client()
        for key in keys:
            obj = client.get_object(Bucket=self._settings.r2_bucket, Key=key)
            frames.append(pd.read_parquet(io.BytesIO(obj["Body"].read()), engine="pyarrow"))
        return pd.concat(frames, ignore_index=True)


class FixtureFeatureReader:
    """Deterministic offline feature reader for local development and tests."""

    def load_features(self) -> pd.DataFrame:
        labeled_df, _summary = build_offline_training_dataset()
        return labeled_df


def build_feature_source_reader(
    settings: BatchScoringSettings,
    *,
    env_mode: Literal["local", "prod"],
    source_mode: Literal["auto", "duckdb", "s3", "fixtures"] = "auto",
) -> FeatureSourceReaderProtocol:
    """Resolve the Gold feature reader (DuckDB, S3 Parquet, or offline fixtures)."""
    if source_mode == "fixtures":
        return FixtureFeatureReader()
    if source_mode == "s3":
        return S3FeatureReader(settings=settings.to_r2_storage_settings())

    duckdb_file = resolve_duckdb_path(settings.to_label_builder_settings(), env_mode)
    if source_mode == "duckdb":
        resolved = duckdb_file or (Path("pipelines/dbt") / f"arthala_{env_mode}.duckdb")
        return DuckDBFeatureReader(resolved)

    if duckdb_file is not None:
        logger.info("ml_score.using_duckdb_features", path=str(duckdb_file))
        return DuckDBFeatureReader(duckdb_file)

    logger.info(
        "ml_score.using_s3_features",
        bucket=settings.r2_bucket,
        endpoint=settings.r2_endpoint_url,
    )
    return S3FeatureReader(settings=settings.to_r2_storage_settings())


def _normalize_json_list_str(raw: Any) -> str:
    if isinstance(raw, str):
        parsed = json.loads(raw)
        if isinstance(parsed, list):
            return json.dumps(parsed, ensure_ascii=False)
    if isinstance(raw, list):
        return json.dumps(raw, ensure_ascii=False)
    raise ValueError(f"Expected JSON list for SHAP payload, got {type(raw).__name__}")


def build_ml_score_update_params(
    scored_df: pd.DataFrame,
    *,
    model_version: str,
) -> list[tuple[Any, ...]]:
    """Build validated parameter tuples for ``SQL_UPDATE_MART_SCREENER_ML_SCORES``."""
    if scored_df.empty:
        return []

    safe_version = _clamp_model_version(model_version)
    deduped: dict[str, tuple[Any, ...]] = {}

    for rec in scored_df.to_dict(orient="records"):
        ticker = normalize_idx_ticker(str(rec.get("ticker", "")))
        if not ticker:
            continue

        raw_prob = float(rec["distress_prob"])
        if not math.isfinite(raw_prob):
            raise ValueError(f"Non-finite distress_prob for ticker {ticker}: {raw_prob}")
        prob = round(min(max(raw_prob, 0.0), 1.0), 5)

        risk_tier = str(rec["risk_tier"]).strip().upper()
        if risk_tier not in VALID_RISK_TIERS:
            raise ValueError(f"Invalid risk_tier for ticker {ticker}: {risk_tier!r}")

        shap_en = _normalize_json_list_str(rec["shap_top3_en"])
        shap_id = _normalize_json_list_str(rec["shap_top3_id"])

        deduped[ticker] = (prob, risk_tier, shap_en, shap_id, safe_version, ticker)

    return [deduped[t] for t in sorted(deduped)]


class PostgresMlScoreWriter:
    """Executes PgBouncer-safe chunked ``UPDATE`` batches against ``mart_screener_latest``."""

    def __init__(self, postgres_url: str, *, chunk_size: int = 500) -> None:
        self._postgres_url = postgres_url
        self._chunk_size = max(1, chunk_size)

    def update_screener_ml_scores(self, rows: Sequence[tuple[Any, ...]]) -> int:
        if not rows:
            return 0
        updated = 0
        # prepare_threshold=None ensures compatibility with Neon -pooler PgBouncer transaction mode.
        with psycopg.connect(self._postgres_url, prepare_threshold=None) as conn:
            with conn.cursor() as cur:
                for offset in range(0, len(rows), self._chunk_size):
                    batch = rows[offset : offset + self._chunk_size]
                    cur.executemany(SQL_UPDATE_MART_SCREENER_ML_SCORES, batch)
                    if cur.rowcount is not None and cur.rowcount >= 0:
                        updated += int(cur.rowcount)
                    else:
                        updated += len(batch)
            conn.commit()
        return updated


def write_scored_predictions_s3(
    scored_df: pd.DataFrame,
    *,
    settings: R2StorageSettings,
    model_version: str,
    as_of_dt: date,
    s3_client: S3ObjectClientProtocol | None = None,
) -> str:
    """Archive dated Gold batch predictions Parquet to S3/B2/R2 for drift & audit history."""
    keep_cols = [
        c
        for c in (
            "ticker",
            "fiscal_year",
            "fiscal_quarter",
            "filing_date",
            "as_of_date",
            "distress_prob",
            "risk_tier",
            "shap_top3_en",
            "shap_top3_id",
            "shap_base_value",
        )
        if c in scored_df.columns
    ]
    out_df = scored_df[keep_cols].copy()
    out_df["model_version"] = _clamp_model_version(model_version)
    out_df["scored_at_utc"] = datetime.now(tz=UTC).isoformat()

    buf = io.BytesIO()
    out_df.to_parquet(buf, index=False, engine="pyarrow", compression="snappy")
    payload = buf.getvalue()

    key = f"gold/predictions/dt={as_of_dt.isoformat()}/data.parquet"
    client = s3_client or _make_s3_client(settings)
    client.put_object(
        Bucket=settings.r2_bucket,
        Key=key,
        Body=payload,
        ContentType="application/vnd.apache.parquet",
    )
    uri = f"s3://{settings.r2_bucket}/{key}"
    logger.info(
        "ml_score.predictions_archived_s3",
        bucket=settings.r2_bucket,
        key=key,
        rows=len(out_df),
        bytes_written=len(payload),
    )
    return uri


def _extract_max_feature_date(df: pd.DataFrame) -> date:
    for col in ("as_of_date", "filing_date"):
        if col in df.columns:
            parsed = pd.to_datetime(df[col], errors="coerce").dropna()
            if not parsed.empty:
                ts = parsed.max()
                if isinstance(ts, pd.Timestamp):
                    return ts.date()
    return datetime.now(tz=UTC).date()


class BatchDistressScorer:
    """Orchestrates production model loading, bilingual SHAP scoring, and Neon updates."""

    def __init__(
        self,
        *,
        settings: BatchScoringSettings,
        feature_reader: FeatureSourceReaderProtocol,
        score_writer: MlScoreWriterProtocol,
        run_store: PipelineRunStoreProtocol,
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
        top_k: int = 3,
        allow_missing_model: bool = False,
        write_predictions_s3: bool = False,
        as_of_date: date | None = None,
    ) -> BatchScoreSummary:
        """Score latest IDX tickers with the active production model and update Neon."""
        run_id = self._run_store.start_run(PIPELINE_NAME_BATCH_SCORE)
        try:
            try:
                prod_model = load_production_model(
                    self._settings,
                    model_source=model_source,
                    bundle_path=bundle_path,
                    s3_client=self._s3_client,
                )
            except ProductionModelNotFoundError as exc:
                if not allow_missing_model:
                    raise
                logger.warning(
                    "ml_score.no_production_model_skipping",
                    run_id=run_id,
                    detail=str(exc),
                )
                self._run_store.finish_run(
                    run_id,
                    status="PARTIAL",
                    rows_processed=0,
                    rows_quarantined=0,
                    watermark_value="no_production_model",
                )
                return BatchScoreSummary(
                    run_id=run_id,
                    status="SKIPPED",
                    watermark_value="no_production_model",
                )

            resolved_as_of = as_of_date or datetime.now(tz=UTC).date()
            raw_features = self._feature_reader.load_features()
            latest_features = select_latest_features_per_ticker(
                raw_features,
                as_of_date=resolved_as_of,
            )

            if latest_features.empty:
                wm = f"{datetime.now(tz=UTC).date().isoformat()}|{prod_model.model_version}"
                self._run_store.finish_run(
                    run_id,
                    status="SUCCESS",
                    rows_processed=0,
                    rows_quarantined=0,
                    watermark_value=wm,
                )
                return BatchScoreSummary(
                    run_id=run_id,
                    status="SUCCESS",
                    model_version=prod_model.model_version,
                    model_source=prod_model.source,
                    tickers_scored=0,
                    rows_updated=0,
                    watermark_value=wm,
                )

            explainer = BilingualShapExplainer(
                prod_model.model,
                feature_columns=prod_model.feature_columns,
                risk_thresholds=prod_model.risk_thresholds,
            )
            scored_df = explainer.annotate_predictions_dataframe(latest_features, top_k=top_k)
            params = build_ml_score_update_params(
                scored_df,
                model_version=prod_model.model_version,
            )
            rows_updated = self._score_writer.update_screener_ml_scores(params)

            tier_counts = {"SAFE": 0, "WATCH": 0, "HIGH_RISK": 0}
            for row_tuple in params:
                tier = str(row_tuple[1])
                tier_counts[tier] = tier_counts.get(tier, 0) + 1
            for tier, count in tier_counts.items():
                if count > 0:
                    ML_BATCH_SCORE_ROWS_TOTAL.labels(risk_tier=tier).inc(count)

            max_dt = _extract_max_feature_date(latest_features)
            predictions_uri: str | None = None
            if write_predictions_s3:
                predictions_uri = write_scored_predictions_s3(
                    scored_df,
                    settings=self._settings.to_r2_storage_settings(),
                    model_version=prod_model.model_version,
                    as_of_dt=max_dt,
                    s3_client=self._s3_client,
                )

            watermark = f"{max_dt.isoformat()}|{prod_model.model_version}"
            self._run_store.finish_run(
                run_id,
                status="SUCCESS",
                rows_processed=rows_updated,
                rows_quarantined=0,
                watermark_value=watermark,
            )

            summary = BatchScoreSummary(
                run_id=run_id,
                status="SUCCESS",
                model_version=prod_model.model_version,
                model_source=prod_model.source,
                tickers_scored=len(params),
                rows_updated=rows_updated,
                tier_counts=tier_counts,
                watermark_value=watermark,
                predictions_s3_uri=predictions_uri,
            )
            logger.info(
                "ml_score.completed",
                run_id=run_id,
                model_version=prod_model.model_version,
                model_source=prod_model.source,
                tickers_scored=len(params),
                rows_updated=rows_updated,
                tier_counts=tier_counts,
                watermark_value=watermark,
                predictions_s3_uri=predictions_uri,
            )
            return summary
        except Exception as exc:
            logger.error("ml_score.failed", run_id=run_id, error=str(exc))
            self._run_store.finish_run(
                run_id,
                status="FAILED",
                rows_processed=0,
                rows_quarantined=0,
                watermark_value=None,
            )
            raise


def load_batch_scoring_settings(env_mode: Literal["local", "prod"]) -> BatchScoringSettings:
    """Load settings for ``local`` (``.env``) or ``prod`` (``.env.local`` + ``.env.prod``)."""
    if env_mode == "prod":
        overrides: dict[str, Any] = {}
        for candidate in (Path(".env.local"), Path(".env.prod")):
            if candidate.exists():
                for key, val in dotenv_values(candidate).items():
                    if val is not None and val != "":
                        overrides[key] = val
        if overrides:
            return BatchScoringSettings.model_validate(overrides)
    return BatchScoringSettings()


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for ``python -m pipelines.ml.score``."""
    parser = argparse.ArgumentParser(
        description="Run daily batch LightGBM + bilingual SHAP scoring against Neon Postgres."
    )
    parser.add_argument(
        "--env",
        choices=("local", "prod"),
        default="local",
        help="Target environment ('local' enforces localhost Postgres and S3 safety guardrails).",
    )
    parser.add_argument(
        "--source",
        choices=("auto", "duckdb", "s3", "fixtures"),
        default="auto",
        help="Gold feature source ('auto' prefers dbt DuckDB catalog when present, else S3).",
    )
    parser.add_argument(
        "--model-source",
        choices=("auto", "mlflow", "s3", "local"),
        default="auto",
        help="Active production model resolution order (default: auto).",
    )
    parser.add_argument(
        "--bundle-path",
        default=None,
        help="Optional local path to a model_bundle.joblib file.",
    )
    parser.add_argument(
        "--top-k",
        type=int,
        default=3,
        help="Number of bilingual SHAP drivers per ticker (default: 3).",
    )
    parser.add_argument(
        "--allow-missing-model",
        action="store_true",
        help="Skip cleanly (exit 0) if no production model has been promoted yet.",
    )
    parser.add_argument(
        "--write-predictions-s3",
        action="store_true",
        help="Archive dated Gold predictions Parquet to S3/B2/R2.",
    )
    args = parser.parse_args(argv)

    env_mode: Literal["local", "prod"] = args.env
    source_mode: Literal["auto", "duckdb", "s3", "fixtures"] = args.source
    model_source: Literal["auto", "mlflow", "s3", "local"] = args.model_source

    settings = load_batch_scoring_settings(env_mode)
    target_pg_url = settings.resolved_postgres_url()
    if env_mode == "local":
        assert_local_postgres_url(target_pg_url)
        assert_local_r2_endpoint(settings.r2_endpoint_url)

    feature_reader = build_feature_source_reader(
        settings,
        env_mode=env_mode,
        source_mode=source_mode,
    )
    scorer = BatchDistressScorer(
        settings=settings,
        feature_reader=feature_reader,
        score_writer=PostgresMlScoreWriter(target_pg_url),
        run_store=PostgresPipelineRunStore(target_pg_url),
    )
    scorer.run(
        model_source=model_source,
        bundle_path=Path(args.bundle_path) if args.bundle_path else None,
        top_k=int(args.top_k),
        allow_missing_model=bool(args.allow_missing_model),
        write_predictions_s3=bool(args.write_predictions_s3),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
