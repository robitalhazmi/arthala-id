"""Offline unit & integration tests for ``pipelines/ml/explain.py`` (Task 2.3)."""

from __future__ import annotations

import json
import math

import numpy as np
import pandas as pd
import pytest

from pipelines.ingestion.sync_neon import build_screener_latest_params
from pipelines.ml.explain import (
    BILINGUAL_FEATURE_TEMPLATES,
    BilingualShapExplainer,
    _build_driver_pair,
    _normalize_binary_shap_values,
    _normalize_expected_value,
    classify_risk_tier,
    format_feature_value,
)
from pipelines.ml.labels import MODEL_FEATURE_COLUMNS
from pipelines.ml.train import (
    LightGBMHyperparams,
    build_offline_training_dataset,
    train_and_evaluate,
)


def test_all_model_features_have_complete_bilingual_templates() -> None:
    """Every canonical feature must define complete English & Bahasa Indonesia templates."""
    missing = set(MODEL_FEATURE_COLUMNS) - set(BILINGUAL_FEATURE_TEMPLATES)
    assert not missing, f"Missing bilingual SHAP templates for features: {missing}"

    for feat in MODEL_FEATURE_COLUMNS:
        tpl = BILINGUAL_FEATURE_TEMPLATES[feat]
        assert tpl.label_en and tpl.label_id
        assert tpl.risk_increasing_en and tpl.risk_increasing_id
        assert tpl.risk_reducing_en and tpl.risk_reducing_id
        assert tpl.missing_en and tpl.missing_id
        assert tpl.risk_increasing_en != tpl.risk_increasing_id

        fmt_en = format_feature_value(1.25, tpl.unit, lang="en")
        fmt_id = format_feature_value(1.25, tpl.unit, lang="id")
        assert fmt_en and fmt_id
        assert format_feature_value(None, tpl.unit, lang="en") == "N/A"
        assert format_feature_value(float("nan"), tpl.unit, lang="id") == "N/A"

        # Ensure `{value}` placeholder formats cleanly for both directions
        assert tpl.risk_increasing_en.format(value=fmt_en)
        assert tpl.risk_increasing_id.format(value=fmt_id)
        assert tpl.risk_reducing_en.format(value=fmt_en)
        assert tpl.risk_reducing_id.format(value=fmt_id)


def test_tree_explainer_additivity_and_bilingual_top3_drivers() -> None:
    """Verify exact TreeSHAP additivity against LightGBM log-odds and bilingual Top-3 output."""
    labeled_df, summary = build_offline_training_dataset(horizon_days=365)
    hp = LightGBMHyperparams(n_estimators=40, learning_rate=0.08, num_leaves=15, max_depth=4)
    train_res = train_and_evaluate(labeled_df, summary, hyperparams=hp, n_cv_splits=2)

    explainer = BilingualShapExplainer(train_res.model, feature_columns=train_res.feature_columns)
    latest_q = labeled_df[
        (labeled_df["fiscal_year"] == 2026) & (labeled_df["fiscal_quarter"] == 3)
    ].reset_index(drop=True)

    # 1. Mathematical exactness: base_value + sum(SHAP_i) == raw log-odds margin
    x_mat, shap_mat = explainer.compute_shap_matrix(latest_q)
    raw_margins = np.asarray(train_res.model.predict(x_mat, raw_score=True), dtype=float).ravel()
    reconstructed = explainer.base_value + np.sum(shap_mat, axis=1)
    assert np.allclose(reconstructed, raw_margins, atol=1e-4)

    # 2. Bilingual Top-3 driver structure & ranking
    explanations = explainer.explain_dataframe(latest_q, top_k=3)
    assert len(explanations) == len(latest_q)
    by_ticker = {exp.ticker: exp for exp in explanations}

    wskt = by_ticker["WSKT"]
    assert wskt.risk_tier == "HIGH_RISK"
    assert wskt.distress_prob >= 0.65
    assert len(wskt.shap_top3_en) == 3
    assert len(wskt.shap_top3_id) == 3
    # Sorted strictly by |shap_value| descending
    abs_impacts = [abs(d.shap_value) for d in wskt.shap_top3_en]
    assert abs_impacts == sorted(abs_impacts, reverse=True)
    # Primary driver on distressed WSKT increases risk
    assert wskt.shap_top3_en[0].direction == "increases_risk"
    assert wskt.shap_top3_en[0].shap_value > 0.0

    # EN and ID arrays must stay 1:1 aligned on feature, value, direction, and magnitude
    for en_d, id_d in zip(wskt.shap_top3_en, wskt.shap_top3_id, strict=True):
        assert en_d.feature == id_d.feature
        assert en_d.shap_value == id_d.shap_value
        assert en_d.direction == id_d.direction
        assert en_d.impact_magnitude == id_d.impact_magnitude
        assert en_d.reason != id_d.reason

    # Healthy bank BBCA should be SAFE with risk-reducing top driver
    bbca = by_ticker["BBCA"]
    assert bbca.risk_tier == "SAFE"
    assert bbca.distress_prob < 0.30
    assert bbca.shap_top3_en[0].direction == "reduces_risk"
    assert bbca.shap_top3_en[0].shap_value < 0.0

    # Raw Booster compatibility check
    booster_explainer = BilingualShapExplainer(
        train_res.model.booster_,
        feature_columns=train_res.feature_columns,
    )
    booster_exps = booster_explainer.explain_dataframe(latest_q.head(2), top_k=3)
    assert len(booster_exps) == 2
    assert math.isclose(booster_exps[0].distress_prob, explanations[0].distress_prob, abs_tol=1e-4)


def test_single_row_missing_values_and_neon_jsonb_annotation() -> None:
    """Verify explain_single, missing feature handling, and sync_neon JSONB compatibility."""
    labeled_df, summary = build_offline_training_dataset(horizon_days=365)
    hp = LightGBMHyperparams(n_estimators=25, learning_rate=0.1, num_leaves=7, max_depth=3)
    train_res = train_and_evaluate(labeled_df, summary, hyperparams=hp, n_cv_splits=2)

    explainer = BilingualShapExplainer(train_res.model, feature_columns=train_res.feature_columns)
    latest_q = labeled_df[
        (labeled_df["fiscal_year"] == 2026) & (labeled_df["fiscal_quarter"] == 3)
    ].reset_index(drop=True)

    # Single-row explanation (FastAPI online inference contract)
    wskt_row = latest_q[latest_q["ticker"] == "WSKT"].iloc[0].to_dict()
    single_exp = explainer.explain_single(wskt_row, ticker="WSKT", top_k=3)
    assert single_exp.ticker == "WSKT"
    en_json, id_json = single_exp.to_json_pair()
    parsed_en = json.loads(en_json)
    parsed_id = json.loads(id_json)
    assert len(parsed_en) == 3 and len(parsed_id) == 3
    assert set(parsed_en[0].keys()) == {
        "feature",
        "label",
        "feature_value",
        "formatted_value",
        "shap_value",
        "direction",
        "impact_magnitude",
        "reason",
    }

    # Missing value handling on single-row explanation
    missing_row = dict(wskt_row)
    missing_row["accruals_ratio"] = float("nan")
    missing_row["rev_growth_yoy_pct"] = None
    missing_exp = explainer.explain_single(missing_row, ticker="WSKT", top_k=3)
    assert len(missing_exp.shap_top3_en) == 3

    # Missing template rendering explicitly
    en_miss, id_miss = _build_driver_pair("accruals_ratio", None, 0.42)
    assert en_miss.feature_value is None
    assert en_miss.formatted_value == "N/A"
    assert "Missing" in en_miss.reason
    assert "tidak tersedia" in id_miss.reason

    # Annotate DataFrame and verify direct compatibility with sync_neon parameter builder
    annotated = explainer.annotate_predictions_dataframe(latest_q.head(4), top_k=3)
    annotated["as_of_date"] = "2026-11-28"
    annotated["close_price"] = 5000.0
    annotated["model_version"] = "arthala-distress-lgbm-v1"
    neon_params = build_screener_latest_params(annotated)
    assert len(neon_params) == 4
    assert len(json.loads(neon_params[0][18])) == 3  # shap_top3_en JSONB
    assert len(json.loads(neon_params[0][19])) == 3  # shap_top3_id JSONB

    # Empty DataFrame & invalid top_k guards
    assert explainer.explain_dataframe(pd.DataFrame(columns=latest_q.columns)) == []
    with pytest.raises(ValueError, match="top_k must be >= 1"):
        explainer.explain_dataframe(latest_q.head(1), top_k=0)


def test_shap_layout_normalization_risk_tiers_and_fallback_driver() -> None:
    """Verify 2D/3D/list SHAP normalization, expected_value scalars, tiers, and custom features."""
    arr_2d = np.array([[0.1, -0.2], [0.3, 0.4]])
    assert np.allclose(_normalize_binary_shap_values(arr_2d, n_samples=2, n_features=2), arr_2d)
    assert np.allclose(
        _normalize_binary_shap_values([arr_2d * -1.0, arr_2d], n_samples=2, n_features=2),
        arr_2d,
    )
    arr_3d = np.stack([arr_2d * -1.0, arr_2d], axis=2)
    assert np.allclose(_normalize_binary_shap_values(arr_3d, n_samples=2, n_features=2), arr_2d)

    with pytest.raises(ValueError, match="Unexpected SHAP matrix shape"):
        _normalize_binary_shap_values(np.zeros((3, 2)), n_samples=2, n_features=2)

    assert _normalize_expected_value(-1.5) == -1.5
    assert _normalize_expected_value([-1.5, 1.5]) == 1.5
    assert _normalize_expected_value(np.array([-0.8])) == -0.8

    assert classify_risk_tier(0.10) == "SAFE"
    assert classify_risk_tier(0.45) == "WATCH"
    assert classify_risk_tier(0.80) == "HIGH_RISK"

    # Unseen custom feature fallback (future v1.5 / v2 extensibility)
    en_c, id_c = _build_driver_pair("custom_payout_volatility", 0.35, 0.62)
    assert en_c.label == "Custom Payout Volatility"
    assert en_c.impact_magnitude == "high"
    assert "increased financial distress risk" in en_c.reason
    assert "meningkatkan risiko kesulitan keuangan" in id_c.reason
