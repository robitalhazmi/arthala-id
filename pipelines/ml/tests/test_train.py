"""Offline unit & integration tests for ``pipelines/ml/train.py`` (Task 2.2)."""

from __future__ import annotations

import io
import json
import math
from dataclasses import replace
from pathlib import Path

import joblib
import mlflow.lightgbm
import numpy as np
import pandas as pd
import pytest
from mlflow.tracking import MlflowClient

from pipelines.ml.labels import MODEL_FEATURE_COLUMNS
from pipelines.ml.train import (
    LightGBMHyperparams,
    TrainingSettings,
    build_offline_training_dataset,
    compute_classification_metrics,
    compute_scale_pos_weight,
    configure_mlflow_s3_env,
    log_training_run_to_mlflow,
    main,
    prepare_feature_matrix,
    train_and_evaluate,
    validate_no_target_leakage_columns,
)


class FakeS3PutClient:
    """In-memory S3 mock recording uploaded inference bundles and metadata JSON."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_object(
        self,
        *,
        Bucket: str,  # noqa: N803
        Key: str,  # noqa: N803
        Body: bytes,  # noqa: N803
        ContentType: str = "application/octet-stream",  # noqa: N803
    ) -> dict[str, str]:
        self.objects[(Bucket, Key)] = Body
        return {"ContentType": ContentType}


def test_leakage_guard_feature_matrix_and_imbalance_weights() -> None:
    """Verify target-leakage rejection, numeric scrubbing, class weights, and metrics."""
    with pytest.raises(ValueError, match="Target leakage detected"):
        validate_no_target_leakage_columns([*MODEL_FEATURE_COLUMNS, "is_fca_monitoring"])
    with pytest.raises(ValueError, match="Target leakage detected"):
        validate_no_target_leakage_columns(["altman_z_score", "label_distress"])
    with pytest.raises(ValueError, match="must not be empty"):
        validate_no_target_leakage_columns([])

    raw_df = pd.DataFrame(
        [
            {
                "is_banking_sector": True,
                "altman_z_score": 6.5,
                "beneish_m_score": float("inf"),
                "accruals_ratio": float("-inf"),
            },
            {
                "is_banking_sector": False,
                "altman_z_score": 1.2,
                "beneish_m_score": -1.1,
                "accruals_ratio": 0.15,
            },
        ]
    )
    mat = prepare_feature_matrix(
        raw_df,
        feature_columns=(
            "is_banking_sector",
            "altman_z_score",
            "beneish_m_score",
            "accruals_ratio",
        ),
    )
    assert mat["is_banking_sector"].tolist() == [1.0, 0.0]
    assert math.isnan(float(mat.iloc[0]["beneish_m_score"]))
    assert math.isnan(float(mat.iloc[0]["accruals_ratio"]))

    # Class-imbalance weights strictly bounded in [1.0, max_weight]
    assert compute_scale_pos_weight([0] * 90 + [1] * 10, max_weight=25.0) == 9.0
    assert compute_scale_pos_weight([0] * 500 + [1] * 2, max_weight=25.0) == 25.0
    assert compute_scale_pos_weight([0, 1, 1, 1], max_weight=25.0) == 1.0
    assert compute_scale_pos_weight([0, 0, 0], max_weight=25.0) == 1.0

    # Metrics check (both balanced and degenerate 1-class)
    m = compute_classification_metrics([0, 0, 1, 1], [0.05, 0.15, 0.85, 0.95])
    assert m.pr_auc == 1.0
    assert m.roc_auc == 1.0
    assert m.brier_score < 0.05
    assert m.f1_at_50 == 1.0

    m_single = compute_classification_metrics([0, 0, 0], [0.1, 0.2, 0.3])
    assert m_single.roc_auc is None
    assert m_single.pr_auc == 0.0


def test_time_based_cv_training_and_holdout_evaluation() -> None:
    """Verify expanding-window CV, zero temporal overlap, and banking vs distressed scoring."""
    labeled_df, summary = build_offline_training_dataset(horizon_days=365)
    assert summary.rows_total == 176
    assert summary.positives_total >= 10
    assert "is_fca_monitoring" not in labeled_df.columns

    hp = LightGBMHyperparams(n_estimators=50, learning_rate=0.08, num_leaves=15, max_depth=4)
    result = train_and_evaluate(labeled_df, summary, hyperparams=hp, n_cv_splits=3)

    assert len(result.fold_results) == 3
    for fr in result.fold_results:
        assert fr.train_max_date < fr.val_min_date
        assert fr.scale_pos_weight >= 1.0
        assert 0.0 <= fr.metrics.brier_score <= 1.0
        assert 0.0 <= fr.metrics.pr_auc <= 1.0

    assert result.holdout_train_max_date < result.holdout_test_min_date
    assert result.holdout_metrics.pr_auc >= 0.80
    assert result.holdout_metrics.roc_auc is not None and result.holdout_metrics.roc_auc >= 0.80
    assert result.holdout_metrics.brier_score <= 0.25
    assert set(result.feature_importances.keys()) == set(MODEL_FEATURE_COLUMNS)

    # Verify banking issuers stay low-risk while distressed WSKT scores high-risk
    latest_q = labeled_df[
        (labeled_df["fiscal_year"] == 2026) & (labeled_df["fiscal_quarter"] == 3)
    ].copy()
    x_latest = prepare_feature_matrix(latest_q, result.feature_columns)
    probs = np.asarray(result.model.predict_proba(x_latest), dtype=float)[:, 1]
    prob_by_ticker = dict(zip(latest_q["ticker"].tolist(), probs.tolist(), strict=True))

    for bank in ("BBCA", "BBRI", "BMRI", "BBNI"):
        assert prob_by_ticker[bank] < 0.30, f"Bank {bank} false positive: {prob_by_ticker[bank]}"
    for corp in ("ASII", "TLKM", "UNVR", "GOTO"):
        assert prob_by_ticker[corp] < 0.30, f"Corp {corp} false positive: {prob_by_ticker[corp]}"
    assert prob_by_ticker["WSKT"] >= 0.65, f"WSKT distress missed: {prob_by_ticker['WSKT']}"

    # Out-of-sample live-shaped blue-chip check (single-ticker sector cume_dist=100, high EPS,
    # missing YoY growth NaN, bank/non-bank spread) must score SAFE (< 0.30) while WSKT >= 0.65.
    live_shaped = pd.DataFrame(
        [
            {
                "ticker": "ASII",
                "is_banking_sector": False,
                "annualized_eps": 725.0,
                "per_ttm": 7.06,
                "pbv": 0.85,
                "roe_pct": 12.10,
                "der": 0.96,
                "leverage_assets_ratio": 0.433,
                "equity_to_assets_ratio": 0.453,
                "rev_growth_yoy_pct": float("nan"),
                "net_inc_growth_yoy_pct": float("nan"),
                "dividend_yield_pct": 7.62,
                "dividend_streak_3y": 1,
                "accruals_ratio": -0.025,
                "altman_z_score": 6.77,
                "beneish_m_score": -2.59,
                "short_term_debt_pressure": 0.95,
                "altman_z_sector_pct": 100.0,
                "roe_sector_pct": 100.0,
                "der_sector_pct": 100.0,
                "accruals_sector_pct": 100.0,
                "beneish_m_sector_pct": 100.0,
            },
            {
                "ticker": "UNVR",
                "is_banking_sector": False,
                "annualized_eps": 147.5,
                "per_ttm": 14.85,
                "pbv": 19.78,
                "roe_pct": 133.2,
                "der": 3.33,
                "leverage_assets_ratio": 0.769,
                "equity_to_assets_ratio": 0.231,
                "rev_growth_yoy_pct": float("nan"),
                "net_inc_growth_yoy_pct": float("nan"),
                "dividend_yield_pct": 7.95,
                "dividend_streak_3y": 1,
                "accruals_ratio": -0.03,
                "altman_z_score": 4.97,
                "beneish_m_score": -2.62,
                "short_term_debt_pressure": 0.88,
                "altman_z_sector_pct": 100.0,
                "roe_sector_pct": 100.0,
                "der_sector_pct": 100.0,
                "accruals_sector_pct": 100.0,
                "beneish_m_sector_pct": 100.0,
            },
            {
                "ticker": "BBCA",
                "is_banking_sector": True,
                "annualized_eps": 490.8,
                "per_ttm": 12.12,
                "pbv": 2.58,
                "roe_pct": 21.27,
                "der": 4.79,
                "leverage_assets_ratio": 0.827,
                "equity_to_assets_ratio": 0.173,
                "rev_growth_yoy_pct": float("nan"),
                "net_inc_growth_yoy_pct": float("nan"),
                "dividend_yield_pct": 6.07,
                "dividend_streak_3y": 1,
                "accruals_ratio": 0.0036,
                "altman_z_score": 6.38,
                "beneish_m_score": -2.46,
                "short_term_debt_pressure": 0.0,
                "altman_z_sector_pct": 100.0,
                "roe_sector_pct": 100.0,
                "der_sector_pct": 25.0,
                "accruals_sector_pct": 50.0,
                "beneish_m_sector_pct": 50.0,
            },
            {
                "ticker": "WSKT",
                "is_banking_sector": False,
                "annualized_eps": -148.6,
                "per_ttm": -1.26,
                "pbv": 8.1,
                "roe_pct": -500.0,
                "der": 102.2,
                "leverage_assets_ratio": 0.925,
                "equity_to_assets_ratio": 0.009,
                "rev_growth_yoy_pct": float("nan"),
                "net_inc_growth_yoy_pct": float("nan"),
                "dividend_yield_pct": 0.0,
                "dividend_streak_3y": 0,
                "accruals_ratio": 0.05,
                "altman_z_score": 2.1,
                "beneish_m_score": -2.2,
                "short_term_debt_pressure": 8.5,
                "altman_z_sector_pct": 50.0,
                "roe_sector_pct": 50.0,
                "der_sector_pct": 100.0,
                "accruals_sector_pct": 100.0,
                "beneish_m_sector_pct": 100.0,
            },
        ]
    )
    x_live = prepare_feature_matrix(live_shaped, result.feature_columns)
    live_probs = dict(
        zip(
            live_shaped["ticker"].tolist(),
            np.asarray(result.model.predict_proba(x_live), dtype=float)[:, 1].tolist(),
            strict=True,
        )
    )
    for blue_chip in ("ASII", "UNVR", "BBCA"):
        assert live_probs[blue_chip] < 0.30, (
            f"Live-shaped {blue_chip} scored {live_probs[blue_chip]}"
        )
    assert live_probs["WSKT"] >= 0.65, f"Live-shaped WSKT scored {live_probs['WSKT']}"


def test_mlflow_tracking_registry_staging_alias_and_s3_bundle_upload(tmp_path: Path) -> None:
    """Verify MLflow SQLite tracking, Model Registry staging alias, artifacts, and S3 bundle."""
    labeled_df, summary = build_offline_training_dataset(horizon_days=365)
    hp = LightGBMHyperparams(n_estimators=30, learning_rate=0.1, num_leaves=7, max_depth=3)
    result = train_and_evaluate(labeled_df, summary, hyperparams=hp, n_cv_splits=2)

    tracking_uri = f"sqlite:///{tmp_path / 'mlflow.db'}"
    artifact_root = (tmp_path / "mlartifacts").resolve().as_uri()
    settings = TrainingSettings(
        MLFLOW_TRACKING_URI=tracking_uri,
        MLFLOW_ARTIFACT_ROOT=artifact_root,
        MLFLOW_EXPERIMENT_NAME="arthala-distress-test",
        MLFLOW_MODEL_NAME="arthala-distress-lgbm-test",
        R2_BUCKET="arthala-lakehouse",
    )
    fake_s3 = FakeS3PutClient()

    logged = log_training_run_to_mlflow(
        result,
        labeled_df,
        settings=settings,
        env_mode="local",
        upload_bundle_s3=True,
        s3_client=fake_s3,
    )

    assert logged.run_id
    assert logged.model_version == "1"
    assert logged.bundle_s3_uri is not None

    # Verify MLflow tracking metadata & Model Registry 'staging' alias
    client = MlflowClient(tracking_uri=tracking_uri)
    run_data = client.get_run(logged.run_id).data
    assert run_data.params["n_estimators"] == "30"
    assert run_data.tags["dataset_sha256"] == summary.dataset_sha256
    assert run_data.tags["author"] == "Robit Al Hazmi"
    assert "cv_pr_auc_mean" in run_data.metrics
    assert "holdout_pr_auc" in run_data.metrics
    assert "holdout_brier_score" in run_data.metrics

    staged_mv = client.get_model_version_by_alias("arthala-distress-lgbm-test", "staging")
    assert str(staged_mv.version) == "1"
    assert staged_mv.run_id == logged.run_id

    # Verify logged MLflow LightGBM model reloads and reproduces predictions
    reloaded_model = mlflow.lightgbm.load_model(logged.model_uri)
    x_check = prepare_feature_matrix(labeled_df.head(5), result.feature_columns)
    orig_pred = np.asarray(result.model.predict_proba(x_check), dtype=float)[:, 1]
    reloaded_pred = np.asarray(reloaded_model.predict_proba(x_check), dtype=float)[:, 1]
    assert np.allclose(orig_pred, reloaded_pred, atol=1e-6)

    # Verify compact joblib inference bundle & metadata uploaded to S3
    bundle_key = (
        f"mlflow-artifacts/bundles/arthala-distress-lgbm-test/{logged.run_id}/model_bundle.joblib"
    )
    meta_key = f"mlflow-artifacts/bundles/arthala-distress-lgbm-test/{logged.run_id}/metadata.json"
    assert ("arthala-lakehouse", bundle_key) in fake_s3.objects
    assert ("arthala-lakehouse", meta_key) in fake_s3.objects

    loaded_bundle = joblib.load(io.BytesIO(fake_s3.objects[("arthala-lakehouse", bundle_key)]))
    assert loaded_bundle["feature_columns"] == list(MODEL_FEATURE_COLUMNS)
    assert loaded_bundle["dataset_sha256"] == summary.dataset_sha256
    loaded_meta = json.loads(fake_s3.objects[("arthala-lakehouse", meta_key)].decode("utf-8"))
    assert loaded_meta["mlflow_run_id"] == logged.run_id


def test_configure_mlflow_s3_env_and_cli_main_offline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify S3v4 path-style env bindings and offline CLI execution."""
    s3_settings = TrainingSettings(
        MLFLOW_ARTIFACT_ROOT="s3://arthala-lakehouse/mlflow-artifacts",
        MLFLOW_S3_ENDPOINT_URL="https://s3.us-east-005.backblazeb2.com",
        R2_ACCESS_KEY_ID="test-key-id",
        R2_SECRET_ACCESS_KEY="password",
        R2_REGION="us-east-005",
    )
    monkeypatch.delenv("MLFLOW_S3_ENDPOINT_URL", raising=False)
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)
    monkeypatch.delenv("AWS_S3_ADDRESSING_STYLE", raising=False)

    configure_mlflow_s3_env(s3_settings)
    assert s3_settings.resolved_s3_endpoint() == "https://s3.us-east-005.backblazeb2.com"

    # Run CLI entrypoint cleanly in offline fixture mode with isolated SQLite + local artifacts
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{tmp_path / 'cli_mlflow.db'}")
    monkeypatch.setenv("MLFLOW_ARTIFACT_ROOT", (tmp_path / "cli_artifacts").resolve().as_uri())
    monkeypatch.setenv("MLFLOW_EXPERIMENT_NAME", "arthala-cli-test")
    monkeypatch.setenv("MLFLOW_MODEL_NAME", "arthala-cli-lgbm")
    monkeypatch.setenv("R2_ENDPOINT_URL", "http://localhost:9000")

    exit_code = main(["--env", "local", "--source", "fixtures", "--n-estimators", "25"])
    assert exit_code == 0


def test_cli_prod_auto_falls_back_on_single_class_lakehouse_while_explicit_s3_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``--env prod --source auto`` handles zero-positive S3 panels without crashing."""
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{tmp_path / 'prod_auto_mlflow.db'}")
    monkeypatch.setenv(
        "MLFLOW_ARTIFACT_ROOT", (tmp_path / "prod_auto_artifacts").resolve().as_uri()
    )
    monkeypatch.setenv("MLFLOW_EXPERIMENT_NAME", "arthala-prod-auto-test")
    monkeypatch.setenv("MLFLOW_MODEL_NAME", "arthala-prod-auto-lgbm")
    monkeypatch.setenv("R2_ENDPOINT_URL", "https://s3.us-east-005.backblazeb2.com")
    monkeypatch.setenv("R2_BUCKET", "arthala-lakehouse")

    # Simulate a live S3 panel containing only healthy blue chips (0 positives).
    offline_df, offline_summary = build_offline_training_dataset(horizon_days=365)
    zero_pos_df = offline_df[offline_df["label_distress"] == 0].head(24).copy()
    zero_pos_summary = replace(
        offline_summary,
        rows_total=len(zero_pos_df),
        positives_total=0,
        positive_rate=0.0,
    )

    sentinel_bundle = object()

    class _FakeReader:
        def load_label_inputs(self) -> object:
            return sentinel_bundle

    from pipelines.ml.labels import build_labeled_training_dataset as orig_build_labeled

    def _patched_build_labeled(bundle: object, **kwargs: object) -> object:
        if bundle is sentinel_bundle:
            return zero_pos_df, zero_pos_summary
        return orig_build_labeled(bundle, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(
        "pipelines.ml.train.build_label_source_reader",
        lambda *_a, **_kw: _FakeReader(),
    )
    monkeypatch.setattr(
        "pipelines.ml.train.build_labeled_training_dataset",
        _patched_build_labeled,
    )
    monkeypatch.setattr(
        "pipelines.ml.train.upload_inference_bundle_s3",
        lambda *_a, **_kw: "s3://arthala-lakehouse/mlflow-artifacts/bundles/mock.joblib",
    )

    # `--source auto` falls back cleanly to the balanced offline panel and succeeds
    assert main(["--env", "prod", "--source", "auto", "--n-estimators", "20"]) == 0

    # Explicit `--source s3` remains strict and fails fast on single-class data
    with pytest.raises(ValueError, match="both positive and negative classes"):
        main(["--env", "prod", "--source", "s3", "--n-estimators", "20"])
