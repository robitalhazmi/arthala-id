"""Offline unit & integration tests for MLflow promotion gate and daily batch scorer (Task 2.4)."""

from __future__ import annotations

import dataclasses
import io
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import duckdb
import joblib
import pandas as pd
import pytest
from botocore.exceptions import ClientError
from mlflow.tracking import MlflowClient

from pipelines.ml.promote import (
    PREVIOUS_PRODUCTION_ALIAS,
    PRODUCTION_ALIAS,
    STAGING_ALIAS,
    ModelVersionMetrics,
    PromotionPolicy,
    build_production_bundle_keys,
    evaluate_promotion_gate,
    promote_staging_to_production,
)
from pipelines.ml.score import (
    PIPELINE_NAME_BATCH_SCORE,
    BatchDistressScorer,
    BatchScoringSettings,
    DuckDBFeatureReader,
    ProductionModelNotFoundError,
    S3FeatureReader,
    load_production_model,
    select_latest_features_per_ticker,
)
from pipelines.ml.score import (
    main as score_cli_main,
)
from pipelines.ml.train import (
    LightGBMHyperparams,
    TrainingResult,
    TrainingSettings,
    build_offline_training_dataset,
    log_training_run_to_mlflow,
    train_and_evaluate,
)


class _InMemoryS3Client:
    """In-memory S3 mock implementing ``list_objects_v2``, ``get_object``, and ``put_object``."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_object(
        self,
        *,
        Bucket: str,  # noqa: N803
        Key: str,  # noqa: N803
        Body: bytes,  # noqa: N803
        ContentType: str = "application/octet-stream",  # noqa: N803
    ) -> dict[str, Any]:
        self.objects[(Bucket, Key)] = bytes(Body)
        return {"ResponseMetadata": {"HTTPStatusCode": 200}, "ContentType": ContentType}

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:  # noqa: N803
        pair = (Bucket, Key)
        if pair not in self.objects:
            raise ClientError(
                {"Error": {"Code": "NoSuchKey", "Message": f"Key not found: {Key}"}},
                "GetObject",
            )
        return {"Body": io.BytesIO(self.objects[pair])}

    def list_objects_v2(self, *, Bucket: str, Prefix: str) -> dict[str, Any]:  # noqa: N803
        contents = [
            {"Key": key, "Size": len(payload)}
            for (bucket, key), payload in sorted(self.objects.items())
            if bucket == Bucket and key.startswith(Prefix)
        ]
        return {"Contents": contents}


class _FakePipelineRunStore:
    """In-memory ``PipelineRunStoreProtocol`` recording ``pipeline_runs`` rows."""

    def __init__(self) -> None:
        self.runs: list[dict[str, Any]] = []

    def start_run(self, pipeline_name: str) -> str:
        run_id = f"run-{len(self.runs) + 1}"
        self.runs.append({"run_id": run_id, "pipeline_name": pipeline_name, "status": "RUNNING"})
        return run_id

    def get_latest_watermark(self, pipeline_name: str) -> str | None:
        for rec in reversed(self.runs):
            if rec["pipeline_name"] == pipeline_name and rec.get("watermark_value"):
                return str(rec["watermark_value"])
        return None

    def finish_run(
        self,
        run_id: str,
        *,
        status: str,
        rows_processed: int,
        rows_quarantined: int,
        watermark_value: str | None,
    ) -> None:
        for rec in self.runs:
            if rec["run_id"] == run_id:
                rec.update(
                    {
                        "status": status,
                        "rows_processed": rows_processed,
                        "rows_quarantined": rows_quarantined,
                        "watermark_value": watermark_value,
                    }
                )
                return


class _FakeScreenerScoreWriter:
    """Simulates ``mart_screener_latest`` targeted ML score updates without touching market cols."""

    def __init__(self, initial_tickers: Sequence[str]) -> None:
        self.table: dict[str, dict[str, Any]] = {
            tkr: {
                "ticker": tkr,
                "close_price": 9850.0,
                "volume": 12_500_000,
                "dividend_yield_pct": 3.5,
                "distress_prob": 0.08,
                "risk_tier": "SAFE",
                "shap_top3_en": "[]",
                "shap_top3_id": "[]",
                "model_version": "rule-baseline-v0",
            }
            for tkr in initial_tickers
        }

    def update_screener_ml_scores(self, rows: Sequence[tuple[Any, ...]]) -> int:
        updated = 0
        for prob, tier, shap_en, shap_id, model_version, ticker in rows:
            if ticker in self.table:
                self.table[ticker].update(
                    {
                        "distress_prob": prob,
                        "risk_tier": tier,
                        "shap_top3_en": shap_en,
                        "shap_top3_id": shap_id,
                        "model_version": model_version,
                    }
                )
                updated += 1
        return updated


def _make_metrics(
    version: str,
    pr_auc: float,
    *,
    brier: float = 0.10,
    roc_auc: float = 0.90,
) -> ModelVersionMetrics:
    return ModelVersionMetrics(
        model_name="arthala-distress-lgbm",
        version=version,
        run_id=f"run-{version}",
        metric_name="holdout_pr_auc",
        pr_auc=pr_auc,
        roc_auc=roc_auc,
        brier_score=brier,
    )


def _clone_result_with_pr_auc(base: TrainingResult, pr_auc: float) -> TrainingResult:
    updated_holdout = dataclasses.replace(base.holdout_metrics, pr_auc=pr_auc)
    return dataclasses.replace(base, holdout_metrics=updated_holdout)


def test_evaluate_promotion_gate_policy_rules() -> None:
    """Verify PR-AUC comparison, bootstrap floor, tie-break, Brier guard, and force override."""
    # Bootstrap first production model above floor
    boot_ok = evaluate_promotion_gate(_make_metrics("1", 0.78), None)
    assert boot_ok.promoted is True
    assert boot_ok.reason == "bootstrap_first_production_model"

    # Reject bootstrap below floor
    boot_low = evaluate_promotion_gate(_make_metrics("1", 0.42), None)
    assert boot_low.promoted is False
    assert boot_low.reason == "candidate_below_min_pr_auc_floor"

    # Candidate strictly beats production baseline
    beat = evaluate_promotion_gate(_make_metrics("2", 0.89), _make_metrics("1", 0.82))
    assert beat.promoted is True
    assert beat.reason == "candidate_beats_production_pr_auc"
    assert beat.pr_auc_delta == pytest.approx(0.07)

    # Candidate below or tied with production is rejected by default
    worse = evaluate_promotion_gate(_make_metrics("2", 0.80), _make_metrics("1", 0.82))
    assert worse.promoted is False
    assert worse.reason == "candidate_did_not_beat_production_pr_auc"

    tied_default = evaluate_promotion_gate(
        _make_metrics("2", 0.82, brier=0.05),
        _make_metrics("1", 0.82, brier=0.12),
    )
    assert tied_default.promoted is False

    # Exact tie with opt-in Brier improvement tiebreaker
    tied_brier = evaluate_promotion_gate(
        _make_metrics("2", 0.82, brier=0.05),
        _make_metrics("1", 0.82, brier=0.12),
        policy=PromotionPolicy(allow_tie_on_better_brier=True),
    )
    assert tied_brier.promoted is True
    assert tied_brier.reason == "candidate_matches_pr_auc_better_brier"

    # Minimum improvement margin guard
    small_gain = evaluate_promotion_gate(
        _make_metrics("2", 0.85),
        _make_metrics("1", 0.82),
        policy=PromotionPolicy(min_pr_auc_improvement=0.05),
    )
    assert small_gain.promoted is False

    # Brier calibration regression guard
    brier_regress = evaluate_promotion_gate(
        _make_metrics("2", 0.90, brier=0.20),
        _make_metrics("1", 0.82, brier=0.10),
        policy=PromotionPolicy(max_brier_regression=0.03),
    )
    assert brier_regress.promoted is False
    assert brier_regress.reason == "candidate_brier_regression_exceeded"

    # Idempotent same-version check, non-finite rejection, and force override
    same_ver = evaluate_promotion_gate(_make_metrics("1", 0.90), _make_metrics("1", 0.90))
    assert same_ver.promoted is False
    assert same_ver.reason == "candidate_already_in_production"

    nan_cand = evaluate_promotion_gate(_make_metrics("2", float("nan")), _make_metrics("1", 0.80))
    assert nan_cand.promoted is False
    assert nan_cand.reason == "candidate_pr_auc_non_finite"

    forced = evaluate_promotion_gate(
        _make_metrics("2", 0.60),
        _make_metrics("1", 0.90),
        policy=PromotionPolicy(force=True),
    )
    assert forced.promoted is True
    assert forced.reason == "forced_promotion_override"


def test_mlflow_promotion_lifecycle_and_daily_batch_scorer_end_to_end(tmp_path: Path) -> None:
    """Verify full MLflow staging -> production gate, S3 pointer, DuckDB read, and Neon scoring."""
    labeled_df, summary = build_offline_training_dataset(horizon_days=365)
    hp = LightGBMHyperparams(n_estimators=25, learning_rate=0.1, num_leaves=7, max_depth=3)
    base_result = train_and_evaluate(labeled_df, summary, hyperparams=hp, n_cv_splits=2)

    mlflow_db = tmp_path / "mlflow.db"
    artifact_dir = tmp_path / "mlartifacts"
    artifact_dir.mkdir(parents=True, exist_ok=True)
    fake_s3 = _InMemoryS3Client()

    train_settings = TrainingSettings(
        APP_ENV="local",
        MLFLOW_TRACKING_URI=f"sqlite:///{mlflow_db}",
        MLFLOW_ARTIFACT_ROOT=artifact_dir.as_uri(),
        MLFLOW_EXPERIMENT_NAME="arthala-distress-promote-test",
        MLFLOW_MODEL_NAME="arthala-distress-lgbm",
        R2_ENDPOINT_URL="http://localhost:9000",
        R2_BUCKET="arthala-lakehouse",
    )

    # 1. Log v1 (holdout_pr_auc=0.72) -> @staging = 1 -> bootstrap promote to @production = 1
    v1_run = log_training_run_to_mlflow(
        _clone_result_with_pr_auc(base_result, 0.72),
        labeled_df,
        settings=train_settings,
        env_mode="local",
        upload_bundle_s3=True,
        s3_client=fake_s3,
    )
    assert v1_run.model_version == "1"

    d1 = promote_staging_to_production(
        settings=train_settings,
        publish_bundle_s3=True,
        s3_client=fake_s3,
    )
    assert d1.promoted is True
    assert d1.reason == "bootstrap_first_production_model"
    assert d1.candidate_version == "1"
    assert d1.production_bundle_s3_uri is not None

    client = MlflowClient(tracking_uri=train_settings.mlflow_tracking_uri)
    assert (
        str(client.get_model_version_by_alias("arthala-distress-lgbm", PRODUCTION_ALIAS).version)
        == "1"
    )

    # 2. Log v2 (holdout_pr_auc=0.68 < 0.72) -> gate MUST reject and keep @production = 1
    v2_run = log_training_run_to_mlflow(
        _clone_result_with_pr_auc(base_result, 0.68),
        labeled_df,
        settings=train_settings,
        env_mode="local",
        upload_bundle_s3=True,
        s3_client=fake_s3,
    )
    assert v2_run.model_version == "2"

    d2 = promote_staging_to_production(
        settings=train_settings,
        publish_bundle_s3=True,
        s3_client=fake_s3,
    )
    assert d2.promoted is False
    assert d2.reason == "candidate_did_not_beat_production_pr_auc"
    assert (
        str(client.get_model_version_by_alias("arthala-distress-lgbm", STAGING_ALIAS).version)
        == "2"
    )
    assert (
        str(client.get_model_version_by_alias("arthala-distress-lgbm", PRODUCTION_ALIAS).version)
        == "1"
    )

    # 3. Log v3 (holdout_pr_auc=0.91 > 0.72) -> dry_run preserves v1, live promotes v3 + archives v1
    v3_run = log_training_run_to_mlflow(
        _clone_result_with_pr_auc(base_result, 0.91),
        labeled_df,
        settings=train_settings,
        env_mode="local",
        upload_bundle_s3=True,
        s3_client=fake_s3,
    )
    assert v3_run.model_version == "3"

    d3_dry = promote_staging_to_production(
        settings=train_settings,
        dry_run=True,
        publish_bundle_s3=True,
        s3_client=fake_s3,
    )
    assert d3_dry.promoted is True
    assert d3_dry.dry_run is True
    assert (
        str(client.get_model_version_by_alias("arthala-distress-lgbm", PRODUCTION_ALIAS).version)
        == "1"
    )

    d3 = promote_staging_to_production(
        settings=train_settings,
        publish_bundle_s3=True,
        s3_client=fake_s3,
    )
    assert d3.promoted is True
    assert d3.reason == "candidate_beats_production_pr_auc"
    assert d3.baseline_version == "1"
    assert d3.candidate_version == "3"
    assert d3.pr_auc_delta == pytest.approx(0.19)

    prod_mv = client.get_model_version_by_alias("arthala-distress-lgbm", PRODUCTION_ALIAS)
    prev_mv = client.get_model_version_by_alias("arthala-distress-lgbm", PREVIOUS_PRODUCTION_ALIAS)
    assert str(prod_mv.version) == "3"
    assert str(prev_mv.version) == "1"
    assert prod_mv.tags["previous_production_version"] == "1"

    bundle_key, meta_key = build_production_bundle_keys("arthala-distress-lgbm")
    assert ("arthala-lakehouse", bundle_key) in fake_s3.objects
    meta = json.loads(fake_s3.objects[("arthala-lakehouse", meta_key)].decode("utf-8"))
    assert meta["model_version"] == "arthala-distress-lgbm-v3"
    assert meta["holdout_pr_auc"] == pytest.approx(0.91)

    # 4. Write Gold `feat_distress_anomaly` into a real DuckDB file and run BatchDistressScorer
    duckdb_path = tmp_path / "arthala_local.duckdb"
    with duckdb.connect(str(duckdb_path)) as con:
        con.register("src_df", labeled_df)
        con.execute("CREATE TABLE feat_distress_anomaly AS SELECT * FROM src_df")

    score_settings = BatchScoringSettings(
        APP_ENV="local",
        DBT_DUCKDB_PATH=str(duckdb_path),
        MLFLOW_TRACKING_URI=f"sqlite:///{mlflow_db}",
        MLFLOW_ARTIFACT_ROOT=artifact_dir.as_uri(),
        MLFLOW_MODEL_NAME="arthala-distress-lgbm",
        R2_ENDPOINT_URL="http://localhost:9000",
        R2_BUCKET="arthala-lakehouse",
    )

    unique_tickers = sorted(labeled_df["ticker"].unique().tolist())
    assert len(unique_tickers) == 16

    fake_writer = _FakeScreenerScoreWriter(unique_tickers)
    fake_runs = _FakePipelineRunStore()
    scorer = BatchDistressScorer(
        settings=score_settings,
        feature_reader=DuckDBFeatureReader(duckdb_path),
        score_writer=fake_writer,
        run_store=fake_runs,
        s3_client=fake_s3,
    )

    res1 = scorer.run(model_source="mlflow", write_predictions_s3=True)
    assert res1.status == "SUCCESS"
    assert res1.model_source == "mlflow"
    assert res1.model_version == "arthala-distress-lgbm-v3"
    assert res1.tickers_scored == 16
    assert res1.rows_updated == 16
    assert sum(res1.tier_counts.values()) == 16
    assert (
        res1.predictions_s3_uri
        == "s3://arthala-lakehouse/gold/predictions/dt=2026-10-28/data.parquet"
    )
    assert res1.watermark_value == "2026-10-28|arthala-distress-lgbm-v3"

    # Market columns preserved while ML columns & bilingual SHAP populated accurately
    wskt = fake_writer.table["WSKT"]
    bbca = fake_writer.table["BBCA"]
    assert wskt["close_price"] == 9850.0
    assert wskt["risk_tier"] == "HIGH_RISK"
    assert wskt["distress_prob"] > bbca["distress_prob"]
    assert bbca["risk_tier"] == "SAFE"
    assert len(json.loads(wskt["shap_top3_en"])) == 3
    assert len(json.loads(wskt["shap_top3_id"])) == 3
    assert wskt["model_version"] == "arthala-distress-lgbm-v3"

    # Verify archived Gold predictions Parquet on S3
    pred_bytes = fake_s3.objects[
        ("arthala-lakehouse", "gold/predictions/dt=2026-10-28/data.parquet")
    ]
    pred_df = pd.read_parquet(io.BytesIO(pred_bytes), engine="pyarrow")
    assert len(pred_df) == 16
    assert set(pred_df["model_version"]) == {"arthala-distress-lgbm-v3"}

    # Re-run using S3 production pointer -> must be 100% idempotent with MLflow load
    snapshot_after_run1 = {t: dict(v) for t, v in fake_writer.table.items()}
    res2 = scorer.run(model_source="s3", write_predictions_s3=False)
    assert res2.status == "SUCCESS"
    assert res2.model_source == "s3"
    assert fake_writer.table == snapshot_after_run1
    assert len(fake_runs.runs) == 2
    assert all(
        r["pipeline_name"] == PIPELINE_NAME_BATCH_SCORE and r["status"] == "SUCCESS"
        for r in fake_runs.runs
    )

    # Verify S3 feature reader + local bundle loader also work seamlessly
    feat_buf = io.BytesIO()
    labeled_df.to_parquet(feat_buf, index=False, engine="pyarrow")
    fake_s3.put_object(
        Bucket="arthala-lakehouse",
        Key="gold/feat_distress_anomaly/fiscal_year=2026/data.parquet",
        Body=feat_buf.getvalue(),
    )
    s3_feat_df = S3FeatureReader(
        settings=score_settings.to_r2_storage_settings(),
        s3_client=fake_s3,
    ).load_features()
    assert len(select_latest_features_per_ticker(s3_feat_df)) == 16

    # Regression: premature 2026-Q4 row dated before FY2026 closes (2026-12-28 < 2027-01-01)
    # must be ignored by select_latest_features_per_ticker so 2026-Q3 wins cleanly.
    premature_row = s3_feat_df[s3_feat_df["ticker"] == "ASII"].iloc[-1:].copy()
    premature_row["fiscal_year"] = 2026
    premature_row["fiscal_quarter"] = 4
    premature_row["filing_date"] = pd.Timestamp("2026-12-28")
    combined_with_premature = pd.concat([s3_feat_df, premature_row], ignore_index=True)
    deduped_latest = select_latest_features_per_ticker(combined_with_premature)
    asii_latest = deduped_latest[deduped_latest["ticker"] == "ASII"].iloc[0]
    assert int(asii_latest["fiscal_quarter"]) == 3

    local_bundle_path = tmp_path / "prod_bundle.joblib"
    local_bundle_path.write_bytes(fake_s3.objects[("arthala-lakehouse", bundle_key)])
    loaded_local = load_production_model(
        score_settings,
        model_source="local",
        bundle_path=local_bundle_path,
    )
    assert loaded_local.source == "local_bundle"
    assert loaded_local.model_version == "arthala-distress-lgbm-v3"


def test_batch_scorer_missing_model_leakage_rejection_and_local_guardrails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify missing-model fail-loud vs allow-skip, leakage rejection, and localhost guardrails."""
    empty_db = tmp_path / "empty_mlflow.db"
    fake_s3 = _InMemoryS3Client()
    settings = BatchScoringSettings(
        APP_ENV="local",
        MLFLOW_TRACKING_URI=f"sqlite:///{empty_db}",
        MLFLOW_MODEL_NAME="arthala-distress-lgbm",
        R2_ENDPOINT_URL="http://localhost:9000",
        R2_BUCKET="arthala-lakehouse",
    )

    fake_writer = _FakeScreenerScoreWriter(["BBCA"])
    fake_runs = _FakePipelineRunStore()

    class _EmptyReader:
        def load_features(self) -> pd.DataFrame:
            return pd.DataFrame()

    scorer = BatchDistressScorer(
        settings=settings,
        feature_reader=_EmptyReader(),
        score_writer=fake_writer,
        run_store=fake_runs,
        s3_client=fake_s3,
    )

    # Default behavior raises ProductionModelNotFoundError and marks pipeline_runs FAILED
    with pytest.raises(ProductionModelNotFoundError):
        scorer.run(model_source="auto", allow_missing_model=False)
    assert fake_runs.runs[-1]["status"] == "FAILED"

    # Opt-in allow_missing_model skips cleanly for bootstrap daily ETL
    skipped = scorer.run(model_source="auto", allow_missing_model=True)
    assert skipped.status == "SKIPPED"
    assert skipped.watermark_value == "no_production_model"
    assert fake_runs.runs[-1]["status"] == "PARTIAL"

    # Reject corrupted bundle containing target-leaking feature column
    labeled_df, summary = build_offline_training_dataset(horizon_days=365)
    hp = LightGBMHyperparams(n_estimators=10, num_leaves=5, max_depth=2)
    res = train_and_evaluate(labeled_df, summary, hyperparams=hp, n_cv_splits=2)
    leaky_bundle = tmp_path / "leaky.joblib"
    joblib.dump(
        {"model": res.model, "feature_columns": ["altman_z_score", "is_fca_monitoring"]},
        leaky_bundle,
    )
    with pytest.raises(ValueError, match="Target leakage detected"):
        load_production_model(settings, model_source="local", bundle_path=leaky_bundle)

    # CLI refuses non-localhost Postgres under `--env local`
    monkeypatch.setenv("DATABASE_URL", "postgresql://user:pass@ep-prod.aws.neon.tech/neondb")
    monkeypatch.setenv("DATABASE_URL_UNPOOLED", "")
    with pytest.raises(RuntimeError, match="non-local host"):
        score_cli_main(["--env", "local", "--source", "fixtures"])
