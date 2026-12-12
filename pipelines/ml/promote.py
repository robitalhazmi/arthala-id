"""MLflow Staging -> Production model promotion gate (Task 2.4).

Implements Section 6.3 of ``docs/Implementation_Plan.md`` and ``AGENTS.md`` §5.3:
- Compares the candidate ``@staging`` (or explicitly specified) MLflow Model Registry version
  against the active ``@production`` baseline strictly on out-of-time ``holdout_pr_auc``
  (with configurable fallback to ``cv_pr_auc_mean`` and optional Brier calibration guard).
- Promotes ``staging`` -> ``production`` ONLY when candidate PR-AUC beats the active
  production baseline (or bootstraps the first production model above the minimum PR-AUC floor).
- Preserves the prior production version under ``@previous-production`` for one-step rollback.
- Publishes the promoted slim ``model_bundle.joblib`` + ``metadata.json`` to the canonical
  production S3/B2/R2 Lakehouse prefix so both daily batch scoring and the low-RAM Coolify
  FastAPI container (<= 450 MiB) can load the active model without running an MLflow server.
"""

from __future__ import annotations

import argparse
import io
import json
import math
import tempfile
from datetime import UTC, datetime
from typing import Any, Literal, Protocol

import boto3
import joblib
import mlflow
import mlflow.lightgbm
import structlog
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient
from prometheus_client import Counter
from pydantic import BaseModel, Field

from pipelines.ingestion.contracts import R2StorageSettings
from pipelines.ml.labels import MODEL_FEATURE_COLUMNS, assert_local_r2_endpoint
from pipelines.ml.train import (
    DEFAULT_RISK_THRESHOLDS,
    TrainingSettings,
    _ensure_sqlite_parent_dir,
    _supports_model_registry,
    configure_mlflow_s3_env,
    load_training_settings,
    validate_no_target_leakage_columns,
)

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

STAGING_ALIAS = "staging"
PRODUCTION_ALIAS = "production"
PREVIOUS_PRODUCTION_ALIAS = "previous-production"

DEFAULT_PRIMARY_METRIC = "holdout_pr_auc"
FALLBACK_PRIMARY_METRIC = "cv_pr_auc_mean"
DEFAULT_MIN_PR_AUC_FLOOR = 0.50

ML_MODEL_PROMOTIONS_TOTAL = Counter(
    "ml_model_promotions_total",
    "Total MLflow model promotion gate evaluations by outcome",
    labelnames=("model_name", "outcome"),
)


class S3ReadWriteProtocol(Protocol):
    """Minimal S3 client protocol for reading candidate bundles and writing production pointers."""

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]: ...  # noqa: N803

    def put_object(
        self,
        *,
        Bucket: str,  # noqa: N803
        Key: str,  # noqa: N803
        Body: bytes,  # noqa: N803
        ContentType: str = ...,  # noqa: N803
    ) -> Any: ...


class PromotionPolicy(BaseModel):
    """Deterministic gating thresholds for Staging -> Production promotion."""

    primary_metric: str = DEFAULT_PRIMARY_METRIC
    fallback_metric: str = FALLBACK_PRIMARY_METRIC
    min_pr_auc_improvement: float = Field(default=0.0, ge=0.0, le=1.0)
    min_pr_auc_floor: float = Field(default=DEFAULT_MIN_PR_AUC_FLOOR, ge=0.0, le=1.0)
    allow_tie_on_better_brier: bool = False
    max_brier_regression: float | None = Field(default=None, ge=0.0, le=1.0)
    force: bool = False


class ModelVersionMetrics(BaseModel):
    """Evaluation snapshot extracted from a registered MLflow model version and its run."""

    model_name: str
    version: str
    run_id: str
    metric_name: str
    pr_auc: float
    roc_auc: float | None = None
    brier_score: float | None = None
    dataset_sha256: str | None = None


class PromotionDecision(BaseModel):
    """Structured audit output from evaluating and applying the promotion gate."""

    promoted: bool
    dry_run: bool = False
    reason: str
    model_name: str
    candidate_version: str
    candidate_run_id: str
    candidate_pr_auc: float
    candidate_roc_auc: float | None = None
    candidate_brier: float | None = None
    baseline_version: str | None = None
    baseline_run_id: str | None = None
    baseline_pr_auc: float | None = None
    baseline_brier: float | None = None
    pr_auc_delta: float | None = None
    production_bundle_s3_uri: str | None = None
    evaluated_at_utc: str


def build_production_bundle_keys(model_name: str) -> tuple[str, str]:
    """Return canonical S3 keys for production ``model_bundle.joblib`` & ``metadata.json``."""
    prefix = f"mlflow-artifacts/bundles/{model_name}/{PRODUCTION_ALIAS}"
    return f"{prefix}/model_bundle.joblib", f"{prefix}/metadata.json"


def _make_s3_client(settings: R2StorageSettings) -> S3ReadWriteProtocol:
    boto_cfg = BotoConfig(
        signature_version="s3v4",
        s3={"addressing_style": "path"},
        retries={"max_attempts": 3, "mode": "standard"},
    )
    client: S3ReadWriteProtocol = boto3.client(
        "s3",
        endpoint_url=settings.r2_endpoint_url,
        aws_access_key_id=settings.r2_access_key_id,
        aws_secret_access_key=settings.r2_secret_access_key,
        region_name=settings.r2_region,
        config=boto_cfg,
    )
    return client


def _resolve_metric_value(
    metrics: dict[str, float],
    primary_metric: str,
    fallback_metric: str,
) -> tuple[str, float]:
    if primary_metric in metrics and math.isfinite(float(metrics[primary_metric])):
        return primary_metric, float(metrics[primary_metric])
    if fallback_metric in metrics and math.isfinite(float(metrics[fallback_metric])):
        return fallback_metric, float(metrics[fallback_metric])
    raise ValueError(
        f"MLflow run is missing both '{primary_metric}' and '{fallback_metric}' metrics"
    )


def fetch_model_version_metrics(
    client: MlflowClient,
    *,
    model_name: str,
    alias: str | None = None,
    version: str | None = None,
    primary_metric: str = DEFAULT_PRIMARY_METRIC,
    fallback_metric: str = FALLBACK_PRIMARY_METRIC,
) -> ModelVersionMetrics | None:
    """Resolve a registered MLflow model version (by alias or explicit version) and its metrics."""
    if alias is None and version is None:
        raise ValueError("Either 'alias' or 'version' must be provided")

    try:
        if version is not None:
            mv = client.get_model_version(name=model_name, version=str(version))
        elif alias is not None:
            mv = client.get_model_version_by_alias(name=model_name, alias=alias)
        else:
            raise ValueError("Either 'alias' or 'version' must be provided")
    except MlflowException as exc:
        err_code = str(getattr(exc, "error_code", ""))
        msg = str(exc).lower()
        if "RESOURCE_DOES_NOT_EXIST" in err_code or "not found" in msg or "does not exist" in msg:
            return None
        raise

    run_id = str(mv.run_id or "").strip()
    if not run_id:
        raise ValueError(f"Model version {model_name} v{mv.version} has no associated MLflow run")

    run = client.get_run(run_id)
    run_metrics = {str(k): float(v) for k, v in run.data.metrics.items()}
    run_tags = {str(k): str(v) for k, v in run.data.tags.items()}

    metric_name, pr_auc = _resolve_metric_value(
        run_metrics,
        primary_metric=primary_metric,
        fallback_metric=fallback_metric,
    )
    roc_auc_raw = run_metrics.get("holdout_roc_auc", run_metrics.get("cv_roc_auc_mean"))
    brier_raw = run_metrics.get("holdout_brier_score", run_metrics.get("cv_brier_mean"))

    return ModelVersionMetrics(
        model_name=model_name,
        version=str(mv.version),
        run_id=run_id,
        metric_name=metric_name,
        pr_auc=pr_auc,
        roc_auc=float(roc_auc_raw)
        if roc_auc_raw is not None and math.isfinite(roc_auc_raw)
        else None,
        brier_score=float(brier_raw)
        if brier_raw is not None and math.isfinite(brier_raw)
        else None,
        dataset_sha256=run_tags.get("dataset_sha256"),
    )


def evaluate_promotion_gate(
    candidate: ModelVersionMetrics,
    baseline: ModelVersionMetrics | None,
    *,
    policy: PromotionPolicy | None = None,
    dry_run: bool = False,
) -> PromotionDecision:
    """Evaluate strictly whether ``candidate`` may be promoted over ``baseline``."""
    cfg = policy or PromotionPolicy()
    now_iso = datetime.now(tz=UTC).isoformat()
    delta = (
        round(candidate.pr_auc - baseline.pr_auc, 6)
        if baseline is not None
        and math.isfinite(candidate.pr_auc)
        and math.isfinite(baseline.pr_auc)
        else None
    )

    def _decision(*, promoted: bool, reason: str) -> PromotionDecision:
        return PromotionDecision(
            promoted=promoted,
            dry_run=dry_run,
            reason=reason,
            model_name=candidate.model_name,
            candidate_version=candidate.version,
            candidate_run_id=candidate.run_id,
            candidate_pr_auc=round(candidate.pr_auc, 6) if math.isfinite(candidate.pr_auc) else 0.0,
            candidate_roc_auc=round(candidate.roc_auc, 6)
            if candidate.roc_auc is not None
            else None,
            candidate_brier=round(candidate.brier_score, 6)
            if candidate.brier_score is not None
            else None,
            baseline_version=baseline.version if baseline is not None else None,
            baseline_run_id=baseline.run_id if baseline is not None else None,
            baseline_pr_auc=round(baseline.pr_auc, 6) if baseline is not None else None,
            baseline_brier=round(baseline.brier_score, 6)
            if baseline is not None and baseline.brier_score is not None
            else None,
            pr_auc_delta=delta,
            evaluated_at_utc=now_iso,
        )

    if not math.isfinite(candidate.pr_auc):
        return _decision(promoted=False, reason="candidate_pr_auc_non_finite")

    if cfg.force:
        return _decision(promoted=True, reason="forced_promotion_override")

    if baseline is not None and candidate.version == baseline.version:
        return _decision(promoted=False, reason="candidate_already_in_production")

    if candidate.pr_auc + 1e-12 < cfg.min_pr_auc_floor:
        return _decision(promoted=False, reason="candidate_below_min_pr_auc_floor")

    if baseline is None:
        return _decision(promoted=True, reason="bootstrap_first_production_model")

    if (
        cfg.max_brier_regression is not None
        and candidate.brier_score is not None
        and baseline.brier_score is not None
        and (candidate.brier_score - baseline.brier_score) > cfg.max_brier_regression + 1e-12
    ):
        return _decision(promoted=False, reason="candidate_brier_regression_exceeded")

    raw_delta = candidate.pr_auc - baseline.pr_auc
    if raw_delta > cfg.min_pr_auc_improvement + 1e-12:
        return _decision(promoted=True, reason="candidate_beats_production_pr_auc")

    if (
        cfg.allow_tie_on_better_brier
        and abs(raw_delta) <= 1e-9
        and candidate.brier_score is not None
        and baseline.brier_score is not None
        and candidate.brier_score < baseline.brier_score - 1e-12
    ):
        return _decision(promoted=True, reason="candidate_matches_pr_auc_better_brier")

    return _decision(promoted=False, reason="candidate_did_not_beat_production_pr_auc")


def _load_candidate_bundle(
    *,
    client: MlflowClient,
    model_name: str,
    candidate_version: str,
    candidate_run_id: str,
    r2_settings: R2StorageSettings,
    s3_client: S3ReadWriteProtocol | None = None,
) -> dict[str, Any]:
    """Load candidate ``model_bundle.joblib`` from S3, MLflow run artifacts, or logged model."""
    # 1. Try existing per-run bundle in S3/B2/R2/MinIO when an S3 client is provided or reachable.
    if s3_client is not None:
        run_bundle_key = (
            f"mlflow-artifacts/bundles/{model_name}/{candidate_run_id}/model_bundle.joblib"
        )
        try:
            obj = s3_client.get_object(Bucket=r2_settings.r2_bucket, Key=run_bundle_key)
            loaded = joblib.load(io.BytesIO(obj["Body"].read()))
            if isinstance(loaded, dict) and "model" in loaded:
                return dict(loaded)
        except (ClientError, KeyError, FileNotFoundError):
            pass

    # 2. Download `inference_bundle/model_bundle.joblib` directly from the MLflow run artifacts.
    with tempfile.TemporaryDirectory() as tmp_dir:
        try:
            downloaded = client.download_artifacts(
                run_id=candidate_run_id,
                path="inference_bundle/model_bundle.joblib",
                dst_path=tmp_dir,
            )
            loaded = joblib.load(downloaded)
            if isinstance(loaded, dict) and "model" in loaded:
                return dict(loaded)
        except Exception as exc:
            logger.debug(
                "ml_promote.mlflow_bundle_fallback",
                run_id=candidate_run_id,
                error=str(exc),
            )

    # 3. Fallback: load the registered LightGBM model directly from MLflow and wrap it.
    model = mlflow.lightgbm.load_model(f"models:/{model_name}/{candidate_version}")
    return {
        "model": model,
        "feature_columns": list(MODEL_FEATURE_COLUMNS),
        "risk_thresholds": dict(DEFAULT_RISK_THRESHOLDS),
        "model_version": f"{model_name}-v{candidate_version}",
        "run_id": candidate_run_id,
    }


def publish_production_bundle_s3(
    bundle: dict[str, Any],
    *,
    settings: R2StorageSettings,
    decision: PromotionDecision,
    s3_client: S3ReadWriteProtocol | None = None,
) -> str:
    """Validate and upload the promoted production ``model_bundle.joblib`` + ``metadata.json``."""
    feature_cols = bundle.get("feature_columns", MODEL_FEATURE_COLUMNS)
    validated_cols = list(validate_no_target_leakage_columns(feature_cols))

    enriched = dict(bundle)
    enriched["feature_columns"] = validated_cols
    enriched["model_version"] = f"{decision.model_name}-v{decision.candidate_version}"
    enriched["mlflow_version"] = decision.candidate_version
    enriched["run_id"] = decision.candidate_run_id
    enriched["promoted_at_utc"] = decision.evaluated_at_utc
    enriched["promotion_reason"] = decision.reason
    enriched["holdout_pr_auc"] = decision.candidate_pr_auc

    client = s3_client or _make_s3_client(settings)
    bundle_key, meta_key = build_production_bundle_keys(decision.model_name)

    buf = io.BytesIO()
    joblib.dump(enriched, buf, compress=3)
    bundle_bytes = buf.getvalue()

    client.put_object(
        Bucket=settings.r2_bucket,
        Key=bundle_key,
        Body=bundle_bytes,
        ContentType="application/octet-stream",
    )

    meta_payload = {k: v for k, v in enriched.items() if k != "model"}
    client.put_object(
        Bucket=settings.r2_bucket,
        Key=meta_key,
        Body=json.dumps(meta_payload, indent=2).encode("utf-8"),
        ContentType="application/json",
    )

    uri = f"s3://{settings.r2_bucket}/{bundle_key}"
    logger.info(
        "ml_promote.production_bundle_published",
        bucket=settings.r2_bucket,
        bundle_key=bundle_key,
        model_version=enriched["model_version"],
        bytes_written=len(bundle_bytes),
    )
    return uri


def promote_staging_to_production(
    *,
    settings: TrainingSettings,
    policy: PromotionPolicy | None = None,
    candidate_version: str | None = None,
    dry_run: bool = False,
    publish_bundle_s3: bool = False,
    s3_client: S3ReadWriteProtocol | None = None,
) -> PromotionDecision:
    """Evaluate ``@staging`` vs ``@production`` in MLflow and promote on PR-AUC improvement."""
    if not _supports_model_registry(settings.mlflow_tracking_uri):
        raise RuntimeError(
            "MLflow Model Registry is required for promotion gating; configure a SQLAlchemy or "
            f"HTTP tracking URI (got: {settings.mlflow_tracking_uri})"
        )

    configure_mlflow_s3_env(settings)
    _ensure_sqlite_parent_dir(settings.mlflow_tracking_uri)
    mlflow.set_tracking_uri(settings.mlflow_tracking_uri)
    client = MlflowClient(tracking_uri=settings.mlflow_tracking_uri)

    cfg = policy or PromotionPolicy()
    model_name = settings.mlflow_model_name

    candidate = fetch_model_version_metrics(
        client,
        model_name=model_name,
        alias=None if candidate_version is not None else STAGING_ALIAS,
        version=candidate_version,
        primary_metric=cfg.primary_metric,
        fallback_metric=cfg.fallback_metric,
    )
    if candidate is None:
        target = f"version={candidate_version}" if candidate_version else f"@{STAGING_ALIAS}"
        raise LookupError(
            f"No candidate model found in MLflow Registry for {model_name} ({target})"
        )

    baseline = fetch_model_version_metrics(
        client,
        model_name=model_name,
        alias=PRODUCTION_ALIAS,
        primary_metric=cfg.primary_metric,
        fallback_metric=cfg.fallback_metric,
    )

    decision = evaluate_promotion_gate(candidate, baseline, policy=cfg, dry_run=dry_run)

    if decision.promoted and not dry_run:
        if baseline is not None and baseline.version != candidate.version:
            client.set_registered_model_alias(
                name=model_name,
                alias=PREVIOUS_PRODUCTION_ALIAS,
                version=baseline.version,
            )

        client.set_registered_model_alias(
            name=model_name,
            alias=PRODUCTION_ALIAS,
            version=candidate.version,
        )
        client.set_model_version_tag(
            name=model_name,
            version=candidate.version,
            key="promoted_at_utc",
            value=decision.evaluated_at_utc,
        )
        client.set_model_version_tag(
            name=model_name,
            version=candidate.version,
            key="promotion_reason",
            value=decision.reason,
        )
        client.set_model_version_tag(
            name=model_name,
            version=candidate.version,
            key="candidate_pr_auc",
            value=f"{decision.candidate_pr_auc:.6f}",
        )
        if baseline is not None:
            client.set_model_version_tag(
                name=model_name,
                version=candidate.version,
                key="previous_production_version",
                value=baseline.version,
            )
            client.set_model_version_tag(
                name=model_name,
                version=candidate.version,
                key="previous_production_pr_auc",
                value=f"{baseline.pr_auc:.6f}",
            )

        if publish_bundle_s3:
            r2_cfg = settings.to_r2_storage_settings()
            bundle = _load_candidate_bundle(
                client=client,
                model_name=model_name,
                candidate_version=candidate.version,
                candidate_run_id=candidate.run_id,
                r2_settings=r2_cfg,
                s3_client=s3_client,
            )
            prod_uri = publish_production_bundle_s3(
                bundle,
                settings=r2_cfg,
                decision=decision,
                s3_client=s3_client,
            )
            decision = decision.model_copy(update={"production_bundle_s3_uri": prod_uri})

    outcome = "dry_run" if dry_run else ("promoted" if decision.promoted else "rejected")
    ML_MODEL_PROMOTIONS_TOTAL.labels(model_name=model_name, outcome=outcome).inc()
    logger.info(
        "ml_promote.evaluated",
        model_name=model_name,
        promoted=decision.promoted,
        dry_run=dry_run,
        reason=decision.reason,
        candidate_version=decision.candidate_version,
        candidate_pr_auc=decision.candidate_pr_auc,
        baseline_version=decision.baseline_version,
        baseline_pr_auc=decision.baseline_pr_auc,
        pr_auc_delta=decision.pr_auc_delta,
        production_bundle_s3_uri=decision.production_bundle_s3_uri,
    )
    return decision


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for ``python -m pipelines.ml.promote``."""
    parser = argparse.ArgumentParser(
        description="Evaluate MLflow @staging vs @production PR-AUC gate and promote if better."
    )
    parser.add_argument(
        "--env",
        choices=("local", "prod"),
        default="local",
        help="Target environment ('local' enforces localhost S3 guardrails).",
    )
    parser.add_argument(
        "--candidate-version",
        default=None,
        help="Explicit MLflow model version to evaluate (defaults to @staging alias).",
    )
    parser.add_argument(
        "--primary-metric",
        default=DEFAULT_PRIMARY_METRIC,
        help="Primary MLflow metric name (default: holdout_pr_auc).",
    )
    parser.add_argument(
        "--min-improvement",
        type=float,
        default=0.0,
        help="Minimum PR-AUC margin required above current production baseline.",
    )
    parser.add_argument(
        "--min-pr-auc-floor",
        type=float,
        default=DEFAULT_MIN_PR_AUC_FLOOR,
        help="Minimum absolute PR-AUC floor required for promotion/bootstrap (default: 0.50).",
    )
    parser.add_argument(
        "--allow-tie-brier",
        action="store_true",
        help="Allow promotion on exact PR-AUC tie if candidate achieves lower Brier score.",
    )
    parser.add_argument(
        "--max-brier-regression",
        type=float,
        default=None,
        help="Optional upper bound on allowed Brier score increase vs production.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Force promotion override (logged explicitly in MLflow tags).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Evaluate gate without mutating MLflow aliases or S3 production pointers.",
    )
    parser.add_argument(
        "--publish-bundle-s3",
        action="store_true",
        help="Upload promoted production model_bundle.joblib to S3/B2/R2.",
    )
    args = parser.parse_args(argv)

    env_mode: Literal["local", "prod"] = args.env
    settings = load_training_settings(env_mode)
    if env_mode == "local":
        assert_local_r2_endpoint(settings.r2_endpoint_url)

    policy = PromotionPolicy(
        primary_metric=str(args.primary_metric),
        min_pr_auc_improvement=float(args.min_improvement),
        min_pr_auc_floor=float(args.min_pr_auc_floor),
        allow_tie_on_better_brier=bool(args.allow_tie_brier),
        max_brier_regression=float(args.max_brier_regression)
        if args.max_brier_regression is not None
        else None,
        force=bool(args.force),
    )

    promote_staging_to_production(
        settings=settings,
        policy=policy,
        candidate_version=str(args.candidate_version) if args.candidate_version else None,
        dry_run=bool(args.dry_run),
        publish_bundle_s3=bool(args.publish_bundle_s3 or env_mode == "prod"),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
