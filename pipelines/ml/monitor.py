"""Evidently AI feature drift monitoring, R2 reporting, and GitHub alerting (Task 2.5).

Implements Section 4 & Section 6.3 of ``docs/Implementation_Plan.md`` and ``AGENTS.md`` §5.3:
- Compares latest quarterly Gold ``feat_distress_anomaly`` feature distributions against the
  historical training baseline (from S3 ``gold/train_distress_dataset/latest.parquet`` or
  strictly earlier historical quarters with zero temporal overlap).
- Computes statistical drift via **Evidently AI** (``DataDriftPreset``) over leak-free
  ``MODEL_FEATURE_COLUMNS`` and generates standalone HTML + structured/raw JSON reports.
- Uploads dated and ``latest`` HTML/JSON reports to S3/B2/R2 under ``monitoring/drift/``.
- Updates ``pipeline_runs.drift_detected`` in Neon / local Postgres for the public ``/status``
  observability dashboard and Prometheus metrics.
- Opens (or deduplicates) a GitHub Issue labeled ``ml-drift`` on drift breach so weekly or
  on-demand retraining (``.github/workflows/ml_retrain.yml``) can respond automatically.
"""

from __future__ import annotations

import argparse
import io
import json
import math
import tempfile
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal, Protocol

import boto3
import httpx
import pandas as pd
import structlog
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
from dotenv import dotenv_values
from evidently import Report
from evidently.presets import DataDriftPreset
from prometheus_client import Counter, Gauge
from pydantic import BaseModel, Field

from pipelines.ingestion.contracts import R2StorageSettings
from pipelines.ingestion.runner import PostgresPipelineRunStore
from pipelines.ingestion.sync_neon import assert_local_postgres_url
from pipelines.ml.labels import MODEL_FEATURE_COLUMNS, assert_local_r2_endpoint
from pipelines.ml.score import (
    BatchScoringSettings,
    FeatureSourceReaderProtocol,
    build_feature_source_reader,
)
from pipelines.ml.train import validate_no_target_leakage_columns

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

PIPELINE_NAME_DRIFT_MONITOR = "ml_drift_monitor"
DEFAULT_DRIFT_SHARE_THRESHOLD = 0.30
DEFAULT_GITHUB_API_BASE = "https://api.github.com"
DRIFT_EXIT_CODE = 2

ML_DRIFT_MONITOR_RUNS_TOTAL = Counter(
    "ml_drift_monitor_runs_total",
    "Total Evidently AI drift monitoring runs by drift outcome",
    labelnames=("drift_detected",),
)
ML_DRIFT_FEATURES_SHARE = Gauge(
    "ml_drift_features_share",
    "Share of monitored distress features exhibiting statistical drift [0, 1]",
)


class DriftMonitorSettings(BatchScoringSettings):
    """Configuration for Evidently drift monitoring, R2 reports, Neon runs, and GitHub issues."""

    drift_share_threshold: float = Field(
        default=DEFAULT_DRIFT_SHARE_THRESHOLD,
        alias="DRIFT_SHARE_THRESHOLD",
    )
    drift_stattest_method: str = Field(
        default="",
        alias="DRIFT_STATTEST_METHOD",
    )
    github_token: str = Field(default="", alias="GITHUB_TOKEN")
    github_repository: str = Field(default="", alias="GITHUB_REPOSITORY")
    github_api_base_url: str = Field(
        default=DEFAULT_GITHUB_API_BASE,
        alias="GITHUB_API_BASE_URL",
    )


class DriftS3Protocol(Protocol):
    """Minimal S3 client protocol for reading training baseline and uploading drift reports."""

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]: ...  # noqa: N803

    def put_object(
        self,
        *,
        Bucket: str,  # noqa: N803
        Key: str,  # noqa: N803
        Body: bytes,  # noqa: N803
        ContentType: str = ...,  # noqa: N803
    ) -> Any: ...


class DriftRunStoreProtocol(Protocol):
    """Persistence interface for ``pipeline_runs`` including ``drift_detected`` status."""

    def start_run(self, pipeline_name: str) -> str: ...

    def finish_run(
        self,
        run_id: str,
        *,
        status: Literal["SUCCESS", "PARTIAL", "FAILED"],
        rows_processed: int,
        rows_quarantined: int,
        watermark_value: str | None,
        drift_detected: bool = False,
    ) -> None: ...


class GitHubIssueResult(BaseModel):
    """Metadata returned when a drift alert GitHub Issue is opened or deduplicated."""

    issue_number: int
    issue_url: str
    created: bool
    title: str


class DriftAlertNotifierProtocol(Protocol):
    """Alerting interface invoked when dataset drift breaches threshold."""

    def notify_drift(
        self,
        report: DriftEvaluationReport,
        *,
        run_id: str,
    ) -> GitHubIssueResult | None: ...


class FeatureDriftResult(BaseModel):
    """Per-feature Evidently statistical drift audit record."""

    feature: str
    method: str
    threshold: float | None = None
    drift_score: float
    drifted: bool
    reference_mean: float | None = None
    current_mean: float | None = None
    reference_missing_pct: float = 0.0
    current_missing_pct: float = 0.0


class DriftEvaluationReport(BaseModel):
    """Structured summary of an Evidently AI quarterly feature drift check."""

    run_id: str | None = None
    evaluated_at_utc: str
    as_of_date: str
    reference_rows: int
    current_rows: int
    reference_max_date: str | None = None
    current_min_date: str | None = None
    current_max_date: str | None = None
    drift_share_threshold: float
    stattest_method: str
    features_evaluated: int
    drifted_features_count: int
    drifted_features_share: float
    drift_detected: bool
    drifted_features: list[str]
    feature_results: list[FeatureDriftResult]
    html_report_s3_uri: str | None = None
    json_report_s3_uri: str | None = None
    raw_json_s3_uri: str | None = None
    github_issue_url: str | None = None
    github_issue_number: int | None = None


def build_drift_report_s3_keys(as_of_dt: date) -> dict[str, str]:
    """Return canonical S3/B2/R2 keys for dated and ``latest`` Evidently drift reports."""
    dated_prefix = f"monitoring/drift/dt={as_of_dt.isoformat()}"
    latest_prefix = "monitoring/drift/latest"
    return {
        "dated_html": f"{dated_prefix}/drift_report.html",
        "dated_summary_json": f"{dated_prefix}/drift_summary.json",
        "dated_raw_json": f"{dated_prefix}/evidently_raw.json",
        "latest_html": f"{latest_prefix}/drift_report.html",
        "latest_summary_json": f"{latest_prefix}/drift_summary.json",
    }


def _make_s3_client(settings: R2StorageSettings) -> DriftS3Protocol:
    boto_cfg = BotoConfig(
        signature_version="s3v4",
        s3={"addressing_style": "path"},
        retries={"max_attempts": 3, "mode": "standard"},
    )
    client: DriftS3Protocol = boto3.client(
        "s3",
        endpoint_url=settings.r2_endpoint_url,
        aws_access_key_id=settings.r2_access_key_id,
        aws_secret_access_key=settings.r2_secret_access_key,
        region_name=settings.r2_region,
        config=boto_cfg,
    )
    return client


def _safe_date_str(series: pd.Series[Any], agg: Literal["min", "max"]) -> str | None:
    parsed = pd.to_datetime(series, errors="coerce").dropna()
    if parsed.empty:
        return None
    ts = parsed.min() if agg == "min" else parsed.max()
    return ts.date().isoformat() if isinstance(ts, pd.Timestamp) else None


def _extract_date_col(df: pd.DataFrame) -> str | None:
    for col in ("filing_date", "as_of_date"):
        if col in df.columns:
            return col
    return None


def split_reference_and_current_features(
    features_df: pd.DataFrame,
    *,
    current_quarters: int = 1,
    min_current_rows: int = 5,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split multi-quarter Gold features chronologically into ``(reference_df, current_df)``.

    Guarantees strict temporal ordering so the latest ``current_quarters`` snapshots are
    evaluated against strictly earlier historical quarters with zero overlap.
    """
    if features_df.empty:
        raise ValueError("Cannot run drift detection on an empty feature DataFrame")
    if current_quarters < 1:
        raise ValueError(f"current_quarters must be >= 1, got {current_quarters}")

    df = features_df.copy()
    has_period_cols = "fiscal_year" in df.columns and "fiscal_quarter" in df.columns
    if has_period_cols:
        fy = pd.to_numeric(df["fiscal_year"], errors="coerce").fillna(-1).astype(int)
        fq = pd.to_numeric(df["fiscal_quarter"], errors="coerce").fillna(-1).astype(int)
        df["_period_key"] = fy * 10 + fq
        unique_periods = sorted(int(p) for p in df["_period_key"].unique() if p >= 0)
        if len(unique_periods) < 2:
            raise ValueError(
                "Need at least 2 distinct fiscal quarters to compare current vs reference drift"
            )
        k = min(current_quarters, len(unique_periods) - 1)
        # Expand current window by one quarter if latest quarter has too few rows.
        while k < len(unique_periods) - 1:
            cutoff_periods = set(unique_periods[-k:])
            if int(df["_period_key"].isin(cutoff_periods).sum()) >= min_current_rows:
                break
            k += 1
        current_periods = set(unique_periods[-k:])
        cur_mask = df["_period_key"].isin(current_periods)
        ref_df = df[~cur_mask].drop(columns=["_period_key"]).reset_index(drop=True)
        cur_df = df[cur_mask].drop(columns=["_period_key"]).reset_index(drop=True)
        return ref_df, cur_df

    date_col = _extract_date_col(df)
    if date_col is None:
        raise ValueError(
            "Feature DataFrame must include ('fiscal_year', 'fiscal_quarter') or a date column"
        )
    parsed_dates = pd.to_datetime(df[date_col], errors="coerce")
    distinct_dates = sorted(parsed_dates.dropna().unique())
    if len(distinct_dates) < 2:
        raise ValueError("Need at least 2 distinct dates to compare current vs reference drift")
    cutoff_date = distinct_dates[-1]
    cur_mask = parsed_dates >= cutoff_date
    ref_df = df[~cur_mask].reset_index(drop=True)
    cur_df = df[cur_mask].reset_index(drop=True)
    return ref_df, cur_df


def load_training_baseline_s3(
    settings: R2StorageSettings,
    *,
    s3_client: DriftS3Protocol | None = None,
) -> pd.DataFrame | None:
    """Load persisted Gold training baseline Parquet from S3/B2/R2 if present."""
    client = s3_client or _make_s3_client(settings)
    key = "gold/train_distress_dataset/latest.parquet"
    try:
        obj = client.get_object(Bucket=settings.r2_bucket, Key=key)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in {"NoSuchKey", "NoSuchBucket", "404"}:
            return None
        raise
    except FileNotFoundError:
        return None
    return pd.read_parquet(io.BytesIO(obj["Body"].read()), engine="pyarrow")


def _prepare_numeric_monitoring_frames(
    reference_df: pd.DataFrame,
    current_df: pd.DataFrame,
    feature_columns: Sequence[str],
) -> tuple[pd.DataFrame, pd.DataFrame, tuple[str, ...]]:
    validated_cols = validate_no_target_leakage_columns(feature_columns)
    usable_cols: list[str] = []
    ref_clean: dict[str, pd.Series[Any]] = {}
    cur_clean: dict[str, pd.Series[Any]] = {}

    for col in validated_cols:
        if col not in reference_df.columns or col not in current_df.columns:
            continue
        r_ser = pd.to_numeric(reference_df[col], errors="coerce").astype("float64")
        c_ser = pd.to_numeric(current_df[col], errors="coerce").astype("float64")
        # Evidently requires at least one non-null observation per side for a column.
        if r_ser.notna().any() and c_ser.notna().any():
            usable_cols.append(col)
            ref_clean[col] = r_ser.reset_index(drop=True)
            cur_clean[col] = c_ser.reset_index(drop=True)

    if not usable_cols:
        raise ValueError("No overlapping non-empty monitored features between reference & current")

    return pd.DataFrame(ref_clean), pd.DataFrame(cur_clean), tuple(usable_cols)


def _safe_mean(series: pd.Series[Any]) -> float | None:
    valid = series.dropna()
    if valid.empty:
        return None
    val = float(valid.mean())
    return round(val, 6) if math.isfinite(val) else None


def _missing_pct(series: pd.Series[Any]) -> float:
    if len(series) == 0:
        return 0.0
    return round(float(series.isna().mean()) * 100.0, 2)


def run_evidently_drift_check(
    reference_df: pd.DataFrame,
    current_df: pd.DataFrame,
    *,
    feature_columns: Sequence[str] = MODEL_FEATURE_COLUMNS,
    drift_share_threshold: float = DEFAULT_DRIFT_SHARE_THRESHOLD,
    stattest_method: str = "",
    as_of_dt: date | None = None,
) -> tuple[DriftEvaluationReport, str, str]:
    """Run Evidently ``DataDriftPreset`` and return ``(report_model, html_str, raw_json_str)``."""
    if not (0.0 < drift_share_threshold <= 1.0):
        raise ValueError(f"drift_share_threshold must be in (0, 1], got {drift_share_threshold}")

    ref_num, cur_num, monitored_cols = _prepare_numeric_monitoring_frames(
        reference_df,
        current_df,
        feature_columns,
    )

    preset_kwargs: dict[str, Any] = {"drift_share": drift_share_threshold}
    cleaned_method = stattest_method.strip()
    if cleaned_method:
        preset_kwargs["method"] = cleaned_method

    evidently_report = Report([DataDriftPreset(**preset_kwargs)], include_tests=True)
    snapshot = evidently_report.run(current_data=cur_num, reference_data=ref_num)

    with tempfile.TemporaryDirectory() as tmp_dir:
        html_path = Path(tmp_dir) / "drift_report.html"
        snapshot.save_html(str(html_path))
        html_str = html_path.read_text(encoding="utf-8")

    raw_json_str = str(snapshot.json())
    snap_dict: dict[str, Any] = json.loads(raw_json_str)

    # Index per-column and dataset test statuses (`FAIL` -> drifted).
    dataset_test_failed: bool | None = None
    col_test_failed: dict[str, bool] = {}
    for test_entry in snap_dict.get("tests", []):
        if not isinstance(test_entry, dict):
            continue
        params = test_entry.get("metric_config", {}).get("params", {})
        metric_type = str(params.get("type", ""))
        status = str(test_entry.get("status", "")).upper()
        if "DriftedColumnsCount" in metric_type:
            dataset_test_failed = status == "FAIL"
        elif "ValueDrift" in metric_type and "column" in params:
            col_test_failed[str(params["column"])] = status == "FAIL"

    drifted_count_metric: int | None = None
    drifted_share_metric: float | None = None
    feature_results: list[FeatureDriftResult] = []

    for metric_entry in snap_dict.get("metrics", []):
        if not isinstance(metric_entry, dict):
            continue
        cfg = metric_entry.get("config", {})
        metric_type = str(cfg.get("type", ""))
        val = metric_entry.get("value")

        if "DriftedColumnsCount" in metric_type and isinstance(val, dict):
            drifted_count_metric = round(float(val.get("count", 0.0)))
            drifted_share_metric = float(val.get("share", 0.0))
        elif "ValueDrift" in metric_type and "column" in cfg:
            col = str(cfg["column"])
            method_used = str(cfg.get("method", cleaned_method or "auto"))
            threshold_raw = cfg.get("threshold")
            threshold_val = float(threshold_raw) if threshold_raw is not None else None
            score_val = float(val) if val is not None and math.isfinite(float(val)) else 0.0
            if col in col_test_failed:
                is_drifted = col_test_failed[col]
            elif threshold_val is not None:
                is_p_value = "p_value" in method_used.lower() or "ks" in method_used.lower()
                is_drifted = score_val < threshold_val if is_p_value else score_val >= threshold_val
            else:
                is_drifted = False

            feature_results.append(
                FeatureDriftResult(
                    feature=col,
                    method=method_used,
                    threshold=threshold_val,
                    drift_score=round(score_val, 6),
                    drifted=is_drifted,
                    reference_mean=_safe_mean(ref_num[col]),
                    current_mean=_safe_mean(cur_num[col]),
                    reference_missing_pct=_missing_pct(ref_num[col]),
                    current_missing_pct=_missing_pct(cur_num[col]),
                )
            )

    drifted_features = sorted(r.feature for r in feature_results if r.drifted)
    features_evaluated = len(feature_results) if feature_results else len(monitored_cols)
    drifted_count = (
        drifted_count_metric if drifted_count_metric is not None else len(drifted_features)
    )
    drifted_share = (
        round(drifted_share_metric, 6)
        if drifted_share_metric is not None
        else round(drifted_count / max(features_evaluated, 1), 6)
    )
    drift_detected = (
        dataset_test_failed
        if dataset_test_failed is not None
        else (drifted_share >= drift_share_threshold)
    )

    ref_date_col = _extract_date_col(reference_df)
    cur_date_col = _extract_date_col(current_df)
    ref_max_dt = _safe_date_str(reference_df[ref_date_col], "max") if ref_date_col else None
    cur_min_dt = _safe_date_str(current_df[cur_date_col], "min") if cur_date_col else None
    cur_max_dt = _safe_date_str(current_df[cur_date_col], "max") if cur_date_col else None
    resolved_as_of = (
        as_of_dt.isoformat()
        if as_of_dt is not None
        else (cur_max_dt or datetime.now(tz=UTC).date().isoformat())
    )

    report_model = DriftEvaluationReport(
        evaluated_at_utc=datetime.now(tz=UTC).isoformat(),
        as_of_date=resolved_as_of,
        reference_rows=len(ref_num),
        current_rows=len(cur_num),
        reference_max_date=ref_max_dt,
        current_min_date=cur_min_dt,
        current_max_date=cur_max_dt,
        drift_share_threshold=drift_share_threshold,
        stattest_method=cleaned_method or "auto",
        features_evaluated=features_evaluated,
        drifted_features_count=drifted_count,
        drifted_features_share=drifted_share,
        drift_detected=drift_detected,
        drifted_features=drifted_features,
        feature_results=sorted(
            feature_results,
            key=lambda item: (not item.drifted, item.feature),
        ),
    )
    return report_model, html_str, raw_json_str


def upload_drift_reports_s3(
    report: DriftEvaluationReport,
    html_str: str,
    raw_json_str: str,
    *,
    settings: R2StorageSettings,
    s3_client: DriftS3Protocol | None = None,
) -> tuple[str, str, str]:
    """Upload dated and ``latest`` Evidently HTML & JSON reports to S3/B2/R2."""
    as_of_dt = date.fromisoformat(report.as_of_date[:10])
    keys = build_drift_report_s3_keys(as_of_dt)
    client = s3_client or _make_s3_client(settings)

    html_bytes = html_str.encode("utf-8")
    raw_json_bytes = raw_json_str.encode("utf-8")
    summary_bytes = report.model_dump_json(indent=2).encode("utf-8")

    client.put_object(
        Bucket=settings.r2_bucket,
        Key=keys["dated_html"],
        Body=html_bytes,
        ContentType="text/html; charset=utf-8",
    )
    client.put_object(
        Bucket=settings.r2_bucket,
        Key=keys["latest_html"],
        Body=html_bytes,
        ContentType="text/html; charset=utf-8",
    )
    client.put_object(
        Bucket=settings.r2_bucket,
        Key=keys["dated_summary_json"],
        Body=summary_bytes,
        ContentType="application/json",
    )
    client.put_object(
        Bucket=settings.r2_bucket,
        Key=keys["latest_summary_json"],
        Body=summary_bytes,
        ContentType="application/json",
    )
    client.put_object(
        Bucket=settings.r2_bucket,
        Key=keys["dated_raw_json"],
        Body=raw_json_bytes,
        ContentType="application/json",
    )

    html_uri = f"s3://{settings.r2_bucket}/{keys['dated_html']}"
    summary_uri = f"s3://{settings.r2_bucket}/{keys['dated_summary_json']}"
    raw_uri = f"s3://{settings.r2_bucket}/{keys['dated_raw_json']}"
    logger.info(
        "ml_monitor.reports_uploaded_s3",
        bucket=settings.r2_bucket,
        html_uri=html_uri,
        summary_uri=summary_uri,
        html_bytes=len(html_bytes),
    )
    return html_uri, summary_uri, raw_uri


def build_drift_issue_payload(
    report: DriftEvaluationReport,
    *,
    run_id: str,
) -> tuple[str, str, list[str]]:
    """Build deterministic GitHub Issue ``(title, markdown_body, labels)`` for drift alerts."""
    title = (
        f"[ML Drift Alert] IDX Distress Feature Drift Detected "
        f"({report.as_of_date} — {report.drifted_features_count}/{report.features_evaluated} "
        f"features)"
    )

    drifted_rows = [r for r in report.feature_results if r.drifted]
    table_lines = [
        "| Feature | Method | Drift Score | Threshold | Ref Mean | Cur Mean |",
        "|---|---|---:|---:|---:|---:|",
    ]
    for item in drifted_rows[:12]:
        thr = f"{item.threshold:.4f}" if item.threshold is not None else "-"
        rmean = f"{item.reference_mean:.4f}" if item.reference_mean is not None else "N/A"
        cmean = f"{item.current_mean:.4f}" if item.current_mean is not None else "N/A"
        table_lines.append(
            f"| `{item.feature}` | `{item.method}` | `{item.drift_score:.6f}` | "
            f"`{thr}` | `{rmean}` | `{cmean}` |"
        )
    if not drifted_rows:
        table_lines.append("| _(none)_ | - | - | - | - | - |")

    body_lines = [
        "## Arthala ID — Automated Evidently AI Drift Alert",
        "",
        f"<!-- arthala-drift-date:{report.as_of_date} -->",
        "",
        "Quarterly feature distributions for the **v1 IDX Financial Distress** model have "
        "breached the configured drift share threshold.",
        "",
        "### Summary",
        f"- **As-Of Date:** `{report.as_of_date}`",
        f"- **Pipeline Run ID:** `{run_id}`",
        f"- **Drifted Features:** `{report.drifted_features_count} / {report.features_evaluated}` "
        f"(`{report.drifted_features_share * 100:.1f}%` >= threshold "
        f"`{report.drift_share_threshold * 100:.1f}%`)",
        f"- **Reference Window:** `{report.reference_rows}` rows "
        f"(up to `{report.reference_max_date or 'N/A'}`)",
        f"- **Current Window:** `{report.current_rows}` rows "
        f"(`{report.current_min_date or 'N/A'}` to `{report.current_max_date or 'N/A'}`)",
        f"- **HTML Report (R2/B2):** `{report.html_report_s3_uri or 'not_uploaded'}`",
        f"- **JSON Summary (R2/B2):** `{report.json_report_s3_uri or 'not_uploaded'}`",
        "",
        "### Drifted Features",
        *table_lines,
        "",
        "### Recommended Remediation",
        "1. Inspect the Evidently HTML report in the Lakehouse bucket.",
        "2. Trigger model retraining and PR-AUC promotion gate evaluation:",
        "   ```bash",
        "   gh workflow run ml_retrain.yml",
        "   ```",
        "",
        "_Opened automatically by `pipelines.ml.monitor` — Arthala ID by Robit Al Hazmi._",
    ]
    return title, "\n".join(body_lines), ["ml-drift", "mlops"]


class GitHubDriftIssueClient:
    """Opens or deduplicates GitHub Issues on Evidently feature drift breaches."""

    def __init__(
        self,
        *,
        token: str,
        repository: str,
        api_base_url: str = DEFAULT_GITHUB_API_BASE,
        http_client: httpx.Client | None = None,
    ) -> None:
        self._token = token.strip()
        self._repository = repository.strip().strip("/")
        self._api_base = api_base_url.rstrip("/")
        self._http_client = http_client

    def _headers(self) -> dict[str, str]:
        return {
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {self._token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "arthala-id-drift-monitor/1.0",
        }

    def notify_drift(
        self,
        report: DriftEvaluationReport,
        *,
        run_id: str,
    ) -> GitHubIssueResult | None:
        if not report.drift_detected:
            return None
        if not self._token or not self._repository or "/" not in self._repository:
            logger.warning(
                "ml_monitor.github_issue_skipped_unconfigured",
                has_token=bool(self._token),
                repository=self._repository,
            )
            return None

        title, body, labels = build_drift_issue_payload(report, run_id=run_id)
        marker = f"<!-- arthala-drift-date:{report.as_of_date} -->"
        issues_url = f"{self._api_base}/repos/{self._repository}/issues"

        owned_client = self._http_client is None
        client = self._http_client or httpx.Client(timeout=15.0)
        try:
            # Deduplicate: skip creating a duplicate open issue for the same drift date.
            list_resp = client.get(
                issues_url,
                headers=self._headers(),
                params={"state": "open", "labels": "ml-drift", "per_page": 30},
            )
            if list_resp.status_code == 200:
                for existing in list_resp.json():
                    if not isinstance(existing, dict) or "pull_request" in existing:
                        continue
                    existing_body = str(existing.get("body") or "")
                    existing_title = str(existing.get("title") or "")
                    if marker in existing_body or report.as_of_date in existing_title:
                        issue_num = int(existing["number"])
                        issue_url = str(existing["html_url"])
                        logger.info(
                            "ml_monitor.github_issue_deduplicated",
                            repository=self._repository,
                            issue_number=issue_num,
                            issue_url=issue_url,
                        )
                        return GitHubIssueResult(
                            issue_number=issue_num,
                            issue_url=issue_url,
                            created=False,
                            title=existing_title,
                        )

            create_resp = client.post(
                issues_url,
                headers=self._headers(),
                json={"title": title, "body": body, "labels": labels},
            )
            if create_resp.status_code == 422:
                # Fallback without custom labels if repo permissions restrict label creation.
                create_resp = client.post(
                    issues_url,
                    headers=self._headers(),
                    json={"title": title, "body": body},
                )
            create_resp.raise_for_status()
            created_data = create_resp.json()
            result = GitHubIssueResult(
                issue_number=int(created_data["number"]),
                issue_url=str(created_data["html_url"]),
                created=True,
                title=title,
            )
            logger.info(
                "ml_monitor.github_issue_created",
                repository=self._repository,
                issue_number=result.issue_number,
                issue_url=result.issue_url,
            )
            return result
        finally:
            if owned_client:
                client.close()


class DriftMonitorRunner:
    """Orchestrates baseline loading, Evidently drift evaluation, R2 upload, Neon & GitHub."""

    def __init__(
        self,
        *,
        settings: DriftMonitorSettings,
        feature_reader: FeatureSourceReaderProtocol,
        run_store: DriftRunStoreProtocol | None = None,
        s3_client: DriftS3Protocol | None = None,
        notifier: DriftAlertNotifierProtocol | None = None,
    ) -> None:
        self._settings = settings
        self._feature_reader = feature_reader
        self._run_store = run_store
        self._s3_client = s3_client
        self._notifier = notifier

    def run(
        self,
        *,
        reference_source: Literal["auto", "s3_training", "temporal"] = "auto",
        current_quarters: int = 1,
        drift_share_threshold: float | None = None,
        stattest_method: str | None = None,
        upload_s3: bool = False,
        output_dir: Path | None = None,
        open_github_issue: bool = False,
    ) -> DriftEvaluationReport:
        """Execute end-to-end drift monitoring and persist telemetry + alerts."""
        run_id = (
            self._run_store.start_run(PIPELINE_NAME_DRIFT_MONITOR)
            if self._run_store is not None
            else f"local-{datetime.now(tz=UTC).strftime('%Y%m%dT%H%M%SZ')}"
        )
        threshold = (
            drift_share_threshold
            if drift_share_threshold is not None
            else self._settings.drift_share_threshold
        )
        method = (
            stattest_method if stattest_method is not None else self._settings.drift_stattest_method
        )

        try:
            all_features = self._feature_reader.load_features()
            temporal_ref, current_df = split_reference_and_current_features(
                all_features,
                current_quarters=current_quarters,
            )

            reference_df = temporal_ref
            if reference_source in {"auto", "s3_training"}:
                s3_baseline: pd.DataFrame | None = None
                try:
                    s3_baseline = load_training_baseline_s3(
                        self._settings.to_r2_storage_settings(),
                        s3_client=self._s3_client,
                    )
                except Exception as exc:
                    if reference_source == "s3_training":
                        raise
                    logger.debug(
                        "ml_monitor.s3_baseline_unavailable_using_temporal",
                        error=str(exc),
                    )

                if s3_baseline is not None and not s3_baseline.empty:
                    reference_df = s3_baseline
                elif reference_source == "s3_training":
                    raise FileNotFoundError(
                        "Training baseline not found at "
                        f"s3://{self._settings.r2_bucket}/gold/train_distress_dataset/latest.parquet"
                    )

            report, html_str, raw_json_str = run_evidently_drift_check(
                reference_df,
                current_df,
                feature_columns=MODEL_FEATURE_COLUMNS,
                drift_share_threshold=threshold,
                stattest_method=method,
            )
            report = report.model_copy(update={"run_id": run_id})

            if upload_s3:
                html_uri, summary_uri, raw_uri = upload_drift_reports_s3(
                    report,
                    html_str,
                    raw_json_str,
                    settings=self._settings.to_r2_storage_settings(),
                    s3_client=self._s3_client,
                )
                report = report.model_copy(
                    update={
                        "html_report_s3_uri": html_uri,
                        "json_report_s3_uri": summary_uri,
                        "raw_json_s3_uri": raw_uri,
                    }
                )

            if output_dir is not None:
                output_dir.mkdir(parents=True, exist_ok=True)
                (output_dir / "drift_report.html").write_text(html_str, encoding="utf-8")
                (output_dir / "drift_summary.json").write_text(
                    report.model_dump_json(indent=2),
                    encoding="utf-8",
                )
                (output_dir / "evidently_raw.json").write_text(raw_json_str, encoding="utf-8")

            if open_github_issue and report.drift_detected:
                notifier = self._notifier or GitHubDriftIssueClient(
                    token=self._settings.github_token,
                    repository=self._settings.github_repository,
                    api_base_url=self._settings.github_api_base_url,
                )
                issue_res = notifier.notify_drift(report, run_id=run_id)
                if issue_res is not None:
                    report = report.model_copy(
                        update={
                            "github_issue_url": issue_res.issue_url,
                            "github_issue_number": issue_res.issue_number,
                        }
                    )

            watermark = (
                f"{report.as_of_date}"
                f"|drift={str(report.drift_detected).lower()}"
                f"|share={report.drifted_features_share:.3f}"
            )
            if self._run_store is not None:
                self._run_store.finish_run(
                    run_id,
                    status="SUCCESS",
                    rows_processed=report.current_rows,
                    rows_quarantined=report.drifted_features_count,
                    watermark_value=watermark,
                    drift_detected=report.drift_detected,
                )

            ML_DRIFT_MONITOR_RUNS_TOTAL.labels(
                drift_detected=str(report.drift_detected).lower()
            ).inc()
            ML_DRIFT_FEATURES_SHARE.set(report.drifted_features_share)

            logger.info(
                "ml_monitor.completed",
                run_id=run_id,
                as_of_date=report.as_of_date,
                drift_detected=report.drift_detected,
                drifted_features_count=report.drifted_features_count,
                features_evaluated=report.features_evaluated,
                drifted_features_share=report.drifted_features_share,
                html_report_s3_uri=report.html_report_s3_uri,
                github_issue_url=report.github_issue_url,
            )
            return report
        except Exception as exc:
            logger.error("ml_monitor.failed", run_id=run_id, error=str(exc))
            if self._run_store is not None:
                self._run_store.finish_run(
                    run_id,
                    status="FAILED",
                    rows_processed=0,
                    rows_quarantined=0,
                    watermark_value=None,
                    drift_detected=False,
                )
            raise


def load_drift_monitor_settings(env_mode: Literal["local", "prod"]) -> DriftMonitorSettings:
    """Load settings for ``local`` (``.env``) or ``prod`` (``.env.local`` + ``.env.prod``)."""
    if env_mode == "prod":
        overrides: dict[str, Any] = {}
        for candidate in (Path(".env.local"), Path(".env.prod")):
            if candidate.exists():
                for key, val in dotenv_values(candidate).items():
                    if val is not None and val != "":
                        overrides[key] = val
        if overrides:
            return DriftMonitorSettings.model_validate(overrides)
    return DriftMonitorSettings()


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for ``python -m pipelines.ml.monitor``."""
    parser = argparse.ArgumentParser(
        description="Run Evidently AI feature drift monitoring, upload reports, and alert on drift."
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
        "--reference-source",
        choices=("auto", "s3_training", "temporal"),
        default="auto",
        help="Reference baseline source ('auto' checks S3 training dataset, else prior quarters).",
    )
    parser.add_argument(
        "--current-quarters",
        type=int,
        default=1,
        help="Number of latest fiscal quarters to include in current evaluation window.",
    )
    parser.add_argument(
        "--drift-share",
        type=float,
        default=None,
        help="Minimum drifted feature share [0, 1] required to flag dataset drift (default: 0.30).",
    )
    parser.add_argument(
        "--method",
        default=None,
        help="Optional Evidently statistical test override (e.g., psi, ks, wasserstein).",
    )
    parser.add_argument(
        "--upload-s3",
        action="store_true",
        help="Upload HTML and JSON drift reports to S3/B2/R2 under monitoring/drift/.",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Optional local directory to write drift_report.html and JSON summaries.",
    )
    parser.add_argument(
        "--open-github-issue",
        action="store_true",
        help="Open (or deduplicate) a GitHub Issue labeled 'ml-drift' when drift is detected.",
    )
    parser.add_argument(
        "--skip-db",
        action="store_true",
        help="Skip writing pipeline_runs telemetry (useful for purely offline local checks).",
    )
    parser.add_argument(
        "--fail-on-drift",
        action="store_true",
        help=f"Exit with code {DRIFT_EXIT_CODE} when drift is detected (for CI automation).",
    )
    args = parser.parse_args(argv)

    env_mode: Literal["local", "prod"] = args.env
    source_mode: Literal["auto", "duckdb", "s3", "fixtures"] = args.source
    reference_source: Literal["auto", "s3_training", "temporal"] = args.reference_source

    settings = load_drift_monitor_settings(env_mode)
    target_pg_url = settings.resolved_postgres_url()
    if env_mode == "local":
        assert_local_r2_endpoint(settings.r2_endpoint_url)
        if not args.skip_db:
            assert_local_postgres_url(target_pg_url)

    feature_reader = build_feature_source_reader(
        settings,
        env_mode=env_mode,
        source_mode=source_mode,
    )
    run_store: DriftRunStoreProtocol | None = (
        None if args.skip_db else PostgresPipelineRunStore(target_pg_url)
    )
    runner = DriftMonitorRunner(
        settings=settings,
        feature_reader=feature_reader,
        run_store=run_store,
    )
    report = runner.run(
        reference_source=reference_source,
        current_quarters=int(args.current_quarters),
        drift_share_threshold=float(args.drift_share) if args.drift_share is not None else None,
        stattest_method=str(args.method) if args.method is not None else None,
        upload_s3=bool(args.upload_s3 or env_mode == "prod"),
        output_dir=Path(args.output_dir) if args.output_dir else None,
        open_github_issue=bool(args.open_github_issue or env_mode == "prod"),
    )
    if args.fail_on_drift and report.drift_detected:
        return DRIFT_EXIT_CODE
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
