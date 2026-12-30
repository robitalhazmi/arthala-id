"""Offline unit & integration tests for v1.5 Dividend Sustainability Predictor (Task 6.1)."""

from __future__ import annotations

import io
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from pipelines.ml.dividend_safety import (
    DIVIDEND_FEATURE_COLUMNS,
    PIPELINE_NAME_DIVIDEND_SAFETY_SCORE,
    BatchDividendSafetyScorer,
    DividendSafetySettings,
    FixtureDividendFeatureReader,
    _predict_cut_proba,
    build_dividend_cut_labels,
    build_offline_dividend_training_dataset,
    classify_dividend_safety_tier,
    explain_dividend_prediction,
    load_production_dividend_model,
    log_dividend_run_to_mlflow,
    select_latest_dividend_features_per_ticker,
    train_and_evaluate_dividend_model,
    validate_no_dividend_leakage_columns,
)
from pipelines.ml.promote import PromotionPolicy, promote_staging_to_production
from pipelines.ml.score import ProductionModelNotFoundError
from pipelines.ml.train import LightGBMHyperparams


class _InMemoryS3:
    """Offline S3 fake supporting list/get/put for MLflow bundles & Gold Parquet."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put_object(
        self,
        *,
        Bucket: str,  # noqa: N803
        Key: str,  # noqa: N803
        Body: bytes,  # noqa: N803
        ContentType: str = "application/octet-stream",  # noqa: N803
    ) -> dict[str, Any]:
        del Bucket, ContentType
        self.objects[Key] = Body
        return {"ETag": "mock-etag"}

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:  # noqa: N803
        del Bucket
        if Key not in self.objects:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def list_objects_v2(self, *, Bucket: str, Prefix: str) -> dict[str, Any]:  # noqa: N803
        del Bucket
        matched = [
            {"Key": k, "Size": len(v)}
            for k, v in sorted(self.objects.items())
            if k.startswith(Prefix)
        ]
        return {"Contents": matched}


class _FakeDividendScoreWriter:
    """Captures targeted ``fct_dividend_calendar`` UPDATE parameter tuples."""

    def __init__(self) -> None:
        self.rows: list[tuple[Any, ...]] = []

    def update_dividend_safety_scores(self, rows: Sequence[tuple[Any, ...]]) -> int:
        self.rows = list(rows)
        return len(self.rows) * 3  # Simulate 3 calendar rows per issuer


class _FakeRunStore:
    """Captures ``pipeline_runs`` start/finish audit calls."""

    def __init__(self) -> None:
        self.started: list[str] = []
        self.finished: list[dict[str, Any]] = []

    def start_run(self, pipeline_name: str) -> str:
        self.started.append(pipeline_name)
        return f"run-{len(self.started)}"

    def finish_run(
        self,
        run_id: str,
        *,
        status: str,
        rows_processed: int,
        rows_quarantined: int,
        watermark_value: str | None = None,
        drift_detected: bool = False,
    ) -> None:
        self.finished.append(
            {
                "run_id": run_id,
                "status": status,
                "rows_processed": rows_processed,
                "rows_quarantined": rows_quarantined,
                "watermark_value": watermark_value,
                "drift_detected": drift_detected,
            }
        )

    def get_latest_watermark(self, pipeline_name: str) -> str | None:
        del pipeline_name
        return None


def test_causal_dividend_cut_labels_enforce_threshold_and_incomplete_cycle_maturity() -> None:
    """Verify >25% cut labeling, true suspension detection, and early-interim non-false-cut."""
    raw = pd.DataFrame(
        [
            # 2023 -> 2024: BBCA grows (+10%) -> 0; UNVR cuts 40% -> 1; WIKA suspends in 2024 -> 1
            {"ticker": "BBCA", "fiscal_year": 2023, "annual_dps": 250.0},
            {"ticker": "BBRI", "fiscal_year": 2023, "annual_dps": 300.0},
            {"ticker": "UNVR", "fiscal_year": 2023, "annual_dps": 150.0},
            {"ticker": "WIKA", "fiscal_year": 2023, "annual_dps": 80.0},
            # 2024 completed payout cycle (3/4 peers paid; WIKA genuinely suspended)
            {"ticker": "BBCA", "fiscal_year": 2024, "annual_dps": 275.0},
            {"ticker": "BBRI", "fiscal_year": 2024, "annual_dps": 240.0},  # -20% (<= 25% cut -> 0)
            {"ticker": "UNVR", "fiscal_year": 2024, "annual_dps": 90.0},  # -40% (> 25% cut -> 1)
            # 2025 early-interim year: only BBCA has paid so far -> peers' 2024 rows stay immature!
            {"ticker": "BBCA", "fiscal_year": 2025, "annual_dps": 310.0},
        ]
    )

    labeled = build_dividend_cut_labels(raw, cut_threshold=0.25)
    by_key: dict[tuple[str, int], dict[str, Any]] = {
        (str(rec["ticker"]), int(rec["fiscal_year"])): {str(k): v for k, v in rec.items()}
        for rec in labeled.to_dict(orient="records")
    }

    assert bool(by_key[("BBCA", 2023)]["is_label_mature"]) is True
    assert int(by_key[("BBCA", 2023)]["label_dividend_cut"]) == 0

    assert bool(by_key[("BBRI", 2023)]["is_label_mature"]) is True
    assert int(by_key[("BBRI", 2023)]["label_dividend_cut"]) == 0  # -20% is NOT >25%

    assert bool(by_key[("UNVR", 2023)]["is_label_mature"]) is True
    assert int(by_key[("UNVR", 2023)]["label_dividend_cut"]) == 1
    assert by_key[("UNVR", 2023)]["label_reason"] == "dps_cut_gt_25pct"

    assert bool(by_key[("WIKA", 2023)]["is_label_mature"]) is True
    assert int(by_key[("WIKA", 2023)]["label_dividend_cut"]) == 1
    assert by_key[("WIKA", 2023)]["label_reason"] == "dividend_suspended"

    # BBCA 2024 has observed 2025 payout -> mature sustained
    assert bool(by_key[("BBCA", 2024)]["is_label_mature"]) is True
    assert int(by_key[("BBCA", 2024)]["label_dividend_cut"]) == 0

    # BBRI & UNVR 2024 must NOT be falsely flagged suspended just because BBCA paid early 2025
    assert bool(by_key[("BBRI", 2024)]["is_label_mature"]) is False
    assert by_key[("BBRI", 2024)]["label_reason"] == "incomplete_next_fy_cycle"
    assert bool(by_key[("UNVR", 2024)]["is_label_mature"]) is False

    # Latest year (2025) is strictly immature
    assert bool(by_key[("BBCA", 2025)]["is_label_mature"]) is False


def test_validate_no_dividend_leakage_columns_rejects_future_targets() -> None:
    """Reject any target or future-DPS column from entering the LightGBM feature matrix."""
    assert validate_no_dividend_leakage_columns(DIVIDEND_FEATURE_COLUMNS) == (
        DIVIDEND_FEATURE_COLUMNS
    )
    with pytest.raises(ValueError, match="leakage"):
        validate_no_dividend_leakage_columns([*DIVIDEND_FEATURE_COLUMNS, "next_fy_annual_dps"])
    with pytest.raises(ValueError, match="leakage"):
        validate_no_dividend_leakage_columns(["payout_ratio_pct", "label_dividend_cut"])
    with pytest.raises(ValueError, match="must not be empty"):
        validate_no_dividend_leakage_columns([])


def test_classify_dividend_safety_tier_boundaries() -> None:
    """Verify SAFE / WATCH / AT_RISK classification thresholds."""
    assert classify_dividend_safety_tier(0.05) == "SAFE"
    assert classify_dividend_safety_tier(0.249) == "SAFE"
    assert classify_dividend_safety_tier(0.25) == "WATCH"
    assert classify_dividend_safety_tier(0.549) == "WATCH"
    assert classify_dividend_safety_tier(0.55) == "AT_RISK"
    assert classify_dividend_safety_tier(0.92) == "AT_RISK"


def test_train_evaluate_and_bilingual_shap_dividend_model() -> None:
    """Verify chronological split training, strong holdout PR-AUC, and EN/ID SHAP drivers."""
    dataset = build_offline_dividend_training_dataset(seed=42)
    result = train_and_evaluate_dividend_model(
        dataset,
        hyperparams=LightGBMHyperparams(
            n_estimators=80,
            learning_rate=0.05,
            num_leaves=15,
            max_depth=4,
            min_child_samples=5,
        ),
        dataset_mode="fixtures",
    )

    assert result.holdout_train_max_year < result.holdout_test_min_year
    assert result.dataset_summary.dataset_mode == "fixtures"
    assert result.dataset_summary.positive_cuts > 0
    assert result.holdout_metrics.pr_auc >= 0.75
    assert result.holdout_metrics.roc_auc is not None
    assert result.holdout_metrics.roc_auc >= 0.80
    assert 0.0 <= result.holdout_metrics.brier_score <= 0.30

    latest = select_latest_dividend_features_per_ticker(dataset)
    bbca_row = latest[latest["ticker"] == "BBCA"]
    wika_row = latest[latest["ticker"] == "WIKA"]
    assert len(bbca_row) == 1 and len(wika_row) == 1

    en_drivers, id_drivers = explain_dividend_prediction(
        result.model,
        wika_row,
        feature_columns=result.feature_columns,
        top_k=3,
    )
    assert len(en_drivers) == 3
    assert len(id_drivers) == 3
    assert [d.feature for d in en_drivers] == [d.feature for d in id_drivers]
    assert all(d.reason.strip() for d in en_drivers)
    assert all(d.reason.strip() for d in id_drivers)


def test_small_real_dataset_supplements_with_offline_prior_gracefully() -> None:
    """Ensure small 8-ticker real windows with <16 mature rows train cleanly via prior fallback."""
    tiny = build_offline_dividend_training_dataset(seed=7).head(6).copy()
    result = train_and_evaluate_dividend_model(
        tiny,
        hyperparams=LightGBMHyperparams(n_estimators=40, num_leaves=7, max_depth=3),
        dataset_mode="real_only",
    )
    assert result.dataset_summary.dataset_mode == "real_plus_prior"
    assert result.holdout_metrics.pr_auc >= 0.60


def test_mlflow_register_promote_and_batch_score_end_to_end(tmp_path: Path) -> None:
    """Verify full v1.5 lifecycle: train -> MLflow @staging -> promote @production -> score."""
    mlflow_db = tmp_path / "mlflow.db"
    artifact_root = (tmp_path / "mlruns").as_uri()
    settings = DividendSafetySettings(
        APP_ENV="local",
        MLFLOW_TRACKING_URI=f"sqlite:///{mlflow_db}",
        MLFLOW_ARTIFACT_ROOT=artifact_root,
        MLFLOW_DIVIDEND_EXPERIMENT_NAME="arthala-dividend-v15-test",
        MLFLOW_DIVIDEND_MODEL_NAME="arthala-dividend-lgbm-test",
        R2_ENDPOINT_URL="http://localhost:9000",
        R2_BUCKET="arthala-lakehouse",
    )
    s3_fake = _InMemoryS3()

    # 1. Before any model exists, BatchDividendSafetyScorer skips gracefully with allow_missing
    writer_skip = _FakeDividendScoreWriter()
    run_store_skip = _FakeRunStore()
    scorer_missing = BatchDividendSafetyScorer(
        settings=settings,
        feature_reader=FixtureDividendFeatureReader(),
        score_writer=writer_skip,
        run_store=run_store_skip,
        s3_client=s3_fake,
    )
    skipped = scorer_missing.run(model_source="s3", allow_missing_model=True)
    assert skipped.status == "SKIPPED"
    assert writer_skip.rows == []
    with pytest.raises(ProductionModelNotFoundError):
        scorer_missing.run(model_source="s3", allow_missing_model=False)

    # 2. Train & log candidate to MLflow @staging + S3 run bundle
    dataset = build_offline_dividend_training_dataset(seed=42)
    train_res = train_and_evaluate_dividend_model(
        dataset,
        hyperparams=LightGBMHyperparams(n_estimators=60, num_leaves=15, max_depth=4),
        dataset_mode="fixtures",
    )
    logged = log_dividend_run_to_mlflow(
        train_res,
        dataset,
        settings=settings,
        env_mode="local",
        upload_bundle_s3=True,
        s3_client=s3_fake,
    )
    assert logged.registered_model_version == "1"
    assert logged.bundle_s3_uri is not None

    # 3. Promote @staging -> @production via PR-AUC gate & publish production S3 pointer
    decision = promote_staging_to_production(
        settings=settings.to_dividend_training_settings(),
        policy=PromotionPolicy(min_pr_auc_floor=0.50),
        publish_bundle_s3=True,
        s3_client=s3_fake,
    )
    assert decision.promoted is True
    assert decision.production_bundle_s3_uri is not None

    loaded = load_production_dividend_model(settings, model_source="s3", s3_client=s3_fake)
    assert loaded.source == "s3"
    assert loaded.feature_columns == DIVIDEND_FEATURE_COLUMNS

    # 4. Run batch scorer -> updates Neon writer, archives Gold Parquet, logs pipeline_runs
    writer = _FakeDividendScoreWriter()
    run_store = _FakeRunStore()
    scorer = BatchDividendSafetyScorer(
        settings=settings,
        feature_reader=FixtureDividendFeatureReader(),
        score_writer=writer,
        run_store=run_store,
        s3_client=s3_fake,
    )
    summary = scorer.run(
        model_source="s3",
        write_predictions_s3=True,
    )
    assert summary.status == "SUCCESS"
    assert summary.tickers_scored == 24
    assert summary.calendar_rows_updated == 72
    assert summary.predictions_s3_uri is not None
    assert sum(summary.tier_counts.values()) == 24
    assert summary.tier_counts["SAFE"] >= 1
    assert summary.tier_counts["AT_RISK"] >= 1
    assert run_store.started == [PIPELINE_NAME_DIVIDEND_SAFETY_SCORE]
    assert run_store.finished[0]["status"] == "SUCCESS"

    # Verify archived Gold Parquet is readable and holds bilingual SHAP columns
    pred_key = summary.predictions_s3_uri.replace("s3://arthala-lakehouse/", "")
    pred_df = pd.read_parquet(io.BytesIO(s3_fake.objects[pred_key]))
    assert len(pred_df) == 24
    expected_cols = {
        "ticker",
        "dividend_cut_prob",
        "dividend_safety_tier",
        "shap_top3_en",
        "shap_top3_id",
    }
    assert expected_cols <= set(pred_df.columns)


def test_incomplete_in_progress_fy_interims_not_labeled_as_cuts_or_scored() -> None:
    """Partial FY2026 interims prior to 2027 RUPS must neither poison labels nor distort scoring."""
    raw_tuples: list[tuple[str, int, float, str]] = [
        # Complete FY2023-2025 across 7 blue-chip IDX issuers (all final RUPS paid Mar-Jun Y+1)
        ("BBCA", 2023, 227.5, "2024-03-22"),
        ("BBRI", 2023, 319.0, "2024-03-13"),
        ("BMRI", 2023, 353.96, "2024-03-19"),
        ("BBNI", 2023, 280.5, "2024-03-14"),
        ("ASII", 2023, 421.0, "2024-05-13"),
        ("TLKM", 2023, 178.5, "2024-05-15"),
        ("UNVR", 2023, 77.0, "2024-06-28"),
        ("BBCA", 2024, 300.0, "2025-03-20"),
        ("BBRI", 2024, 343.4, "2025-04-10"),
        ("BMRI", 2024, 466.18, "2025-04-11"),
        ("BBNI", 2024, 374.06, "2025-04-14"),
        ("ASII", 2024, 406.0, "2025-05-20"),
        ("TLKM", 2024, 212.47, "2025-06-10"),
        ("UNVR", 2024, 88.0, "2025-06-13"),
        ("BBCA", 2025, 336.0, "2026-03-27"),
        ("BBRI", 2025, 346.0, "2026-04-20"),
        ("BMRI", 2025, 476.96, "2026-05-08"),
        ("BBNI", 2025, 349.41, "2026-03-24"),
        ("ASII", 2025, 390.0, "2026-05-04"),
        ("TLKM", 2025, 223.17, "2026-06-17"),
        ("UNVR", 2025, 201.0, "2026-06-12"),
        # In-progress FY2026 interim-only rows as of Dec 2026 (before Mar-Jun 2027 RUPS)
        ("BBCA", 2026, 80.0, "2026-11-27"),
        ("ASII", 2026, 98.0, "2026-10-12"),
        ("BMRI", 2026, 66.0, "2026-09-15"),
        ("UNVR", 2026, 60.0, "2026-12-11"),
    ]
    rows: list[dict[str, Any]] = [
        {"ticker": t, "fiscal_year": fy, "annual_dps": dps, "latest_cum_date": cum}
        for t, fy, dps, cum in raw_tuples
    ]
    raw_df = pd.DataFrame(rows)
    labeled = build_dividend_cut_labels(raw_df, cut_threshold=0.25)
    by_key = {
        (str(r["ticker"]), int(r["fiscal_year"])): r for r in labeled.to_dict(orient="records")
    }

    # FY2026 interim rows stay strictly unlabeled (incomplete_in_progress_fy)
    for tkr in ("BBCA", "ASII", "BMRI", "UNVR"):
        assert bool(by_key[(tkr, 2026)]["is_label_mature"]) is False
        assert by_key[(tkr, 2026)]["label_reason"] == "incomplete_in_progress_fy"

    # FY2025 rows stay immature_latest_fy (ZERO false >25% cuts or suspensions!)
    for tkr in ("BBCA", "BBRI", "BMRI", "BBNI", "ASII", "TLKM", "UNVR"):
        assert bool(by_key[(tkr, 2025)]["is_label_mature"]) is False
        assert by_key[(tkr, 2025)]["label_reason"] == "immature_latest_fy"
        assert bool(by_key[(tkr, 2024)]["is_label_mature"]) is True
        assert int(by_key[(tkr, 2024)]["label_dividend_cut"]) == 0

    # Live scoring selection must pick completed FY2025 (not partial interim FY2026)
    latest = select_latest_dividend_features_per_ticker(raw_df)
    assert len(latest) == 7
    assert set(latest["fiscal_year"].tolist()) == {2025}

    # Mid-RUPS season check (April 2027): 4 banks paid FY2026 finals while TLKM RUPS is June 2027
    mid_rups_tuples = [
        *raw_tuples[:-4],
        ("BBCA", 2026, 350.0, "2027-03-26"),
        ("BBRI", 2026, 355.0, "2027-04-15"),
        ("BMRI", 2026, 480.0, "2027-04-18"),
        ("BBNI", 2026, 360.0, "2027-03-25"),
    ]
    mid_rups_rows = [
        {"ticker": t, "fiscal_year": fy, "annual_dps": dps, "latest_cum_date": cum}
        for t, fy, dps, cum in mid_rups_tuples
    ]
    mid_labeled = build_dividend_cut_labels(pd.DataFrame(mid_rups_rows), cut_threshold=0.25)
    mid_map = {
        (str(r["ticker"]), int(r["fiscal_year"])): r for r in mid_labeled.to_dict(orient="records")
    }
    assert bool(mid_map[("BBCA", 2025)]["is_label_mature"]) is True
    assert int(mid_map[("BBCA", 2025)]["label_dividend_cut"]) == 0
    # TLKM has not held its June 2027 RUPS yet -> must stay immature, not false suspension
    assert bool(mid_map[("TLKM", 2025)]["is_label_mature"]) is False
    assert mid_map[("TLKM", 2025)]["label_reason"] == "incomplete_next_fy_cycle"


def test_degenerate_single_class_holdout_triggers_offline_prior_calibration() -> None:
    """Real panels with single-class chronological holdout must supplement with offline prior."""
    base = build_offline_dividend_training_dataset(seed=11)
    # Build a 21-row >=16 mature panel where FY2021-2022 are all 0 and FY2023 are all 1
    # (the exact degenerate split that previously produced holdout_roc_auc=None, brier=1.0).
    sub = base[base["fiscal_year"].isin([2021, 2022, 2023])].groupby("fiscal_year").head(7).copy()
    sub["is_label_mature"] = True
    sub["label_dividend_cut"] = (sub["fiscal_year"] == 2023).astype("Int64")

    result = train_and_evaluate_dividend_model(
        sub,
        hyperparams=LightGBMHyperparams(n_estimators=60, num_leaves=15, max_depth=4),
        dataset_mode="real_only",
    )
    assert result.dataset_summary.dataset_mode == "real_plus_prior"
    assert result.holdout_metrics.roc_auc is not None
    assert result.holdout_metrics.roc_auc >= 0.75
    assert result.holdout_metrics.brier_score <= 0.25

    # Even with the corrupted single-class real block, supplementing with prior avoids 94% AT_RISK
    bbca_latest = select_latest_dividend_features_per_ticker(base[base["ticker"] == "BBCA"])
    bbca_prob = float(
        _predict_cut_proba(result.model, bbca_latest[list(result.feature_columns)])[0]
    )
    assert classify_dividend_safety_tier(bbca_prob) != "AT_RISK"

    # Realistic 7-blue-chip panel (all sustained FY2023-2024, FY2025 latest, FY2026 interim)
    healthy_panel = base[
        base["ticker"].isin(["BBCA", "BBRI", "BMRI", "BBNI", "ASII", "TLKM", "ICBP"])
        & base["fiscal_year"].isin([2022, 2023, 2024])
    ].copy()
    healthy_panel["is_label_mature"] = healthy_panel["fiscal_year"].isin([2022, 2023])
    healthy_panel["label_dividend_cut"] = pd.Series(
        [0 if yr in (2022, 2023) else None for yr in healthy_panel["fiscal_year"]],
        index=healthy_panel.index,
        dtype="Int64",
    )
    cal_result = train_and_evaluate_dividend_model(
        healthy_panel,
        hyperparams=LightGBMHyperparams(n_estimators=80, num_leaves=15, max_depth=4),
        dataset_mode="real_only",
    )
    assert cal_result.dataset_summary.dataset_mode == "real_plus_prior"
    assert cal_result.holdout_metrics.roc_auc is not None
    assert cal_result.holdout_metrics.roc_auc >= 0.90
    assert cal_result.holdout_metrics.brier_score <= 0.15

    wika_latest = select_latest_dividend_features_per_ticker(base[base["ticker"] == "WIKA"])
    bbca_cal_prob = float(
        _predict_cut_proba(cal_result.model, bbca_latest[list(cal_result.feature_columns)])[0]
    )
    wika_cal_prob = float(
        _predict_cut_proba(cal_result.model, wika_latest[list(cal_result.feature_columns)])[0]
    )
    assert classify_dividend_safety_tier(bbca_cal_prob) == "SAFE"
    assert classify_dividend_safety_tier(wika_cal_prob) == "AT_RISK"
