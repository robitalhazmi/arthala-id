"""Live on-demand LightGBM + bilingual SHAP inference endpoint (``POST /v1/predict/distress``)."""

from __future__ import annotations

from datetime import date
from typing import Any

from fastapi import APIRouter, HTTPException, Request, status

from apps.api.app.core.db import ApiRepositoryProtocol, normalize_ticker_symbol
from apps.api.app.ml.model_loader import DistressInferenceService
from apps.api.app.schemas.api import PredictDistressRequest, PredictDistressResponse

router = APIRouter(prefix="/v1", tags=["ml-inference"])


def _derive_features_from_db(
    profile_row: dict[str, Any],
    latest_fin: dict[str, Any] | None,
    inference_context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Assemble all 21 leak-free model features from Neon tables for ticker-only inference."""
    sub_sector = str(profile_row.get("sub_sector") or "")
    is_bank = "bank" in sub_sector.lower()
    ctx = inference_context or {}

    features: dict[str, Any] = {
        "is_banking_sector": is_bank,
        "annualized_eps": profile_row.get("ttm_eps"),
        "per_ttm": profile_row.get("per_ttm"),
        "pbv": profile_row.get("pbv"),
        "roe_pct": profile_row.get("roe_pct"),
        "der": profile_row.get("der"),
        "rev_growth_yoy_pct": profile_row.get("rev_growth_yoy_pct"),
        "net_inc_growth_yoy_pct": profile_row.get("net_inc_growth_yoy_pct"),
        "dividend_yield_pct": profile_row.get("dividend_yield_pct"),
        "dividend_streak_3y": ctx.get("dividend_streak_3y"),
        "altman_z_score": profile_row.get("altman_z_score"),
        "beneish_m_score": profile_row.get("beneish_m_score"),
        "altman_z_sector_pct": ctx.get("altman_z_sector_pct"),
        "roe_sector_pct": ctx.get("roe_sector_pct"),
        "der_sector_pct": ctx.get("der_sector_pct"),
        "accruals_sector_pct": ctx.get("accruals_sector_pct"),
        "beneish_m_sector_pct": ctx.get("beneish_m_sector_pct"),
    }

    if latest_fin is not None:
        assets = (
            float(latest_fin["total_assets_idr"]) if latest_fin.get("total_assets_idr") else 0.0
        )
        liab = (
            float(latest_fin["total_liabilities_idr"])
            if latest_fin.get("total_liabilities_idr") is not None
            else None
        )
        eq = (
            float(latest_fin["total_equity_idr"])
            if latest_fin.get("total_equity_idr") is not None
            else None
        )
        ni = (
            float(latest_fin["net_income_idr"])
            if latest_fin.get("net_income_idr") is not None
            else None
        )
        ocf = (
            float(latest_fin["operating_cf_idr"])
            if latest_fin.get("operating_cf_idr") is not None
            else None
        )
        st_debt = (
            float(latest_fin["short_term_debt_idr"])
            if latest_fin.get("short_term_debt_idr") is not None
            else None
        )
        cash = (
            float(latest_fin["cash_and_equivalents_idr"])
            if latest_fin.get("cash_and_equivalents_idr") is not None
            else None
        )
        fq = max(1, int(latest_fin.get("fiscal_quarter") or 4))
        ann = 4.0 / float(fq)

        if assets > 0.0:
            if liab is not None:
                features["leverage_assets_ratio"] = round(liab / assets, 6)
            if eq is not None:
                features["equity_to_assets_ratio"] = round(eq / assets, 6)
            if ni is not None and ocf is not None:
                raw_accruals = ((ni - ocf) * ann) / assets
                features["accruals_ratio"] = round(max(-10.0, min(10.0, raw_accruals)), 6)
        if st_debt is not None and ocf is not None:
            # Mirror dbt Gold `feat_distress_anomaly.sql` exactly:
            # short_term_debt_idr / greatest(cash_and_equivalents_idr + operating_cf_idr, 1.0)
            denom = max((cash if cash is not None else 0.0) + ocf, 1.0)
            raw_pressure = st_debt / denom
            features["short_term_debt_pressure"] = round(max(0.0, min(100.0, raw_pressure)), 4)

    return features


@router.post("/predict/distress", response_model=PredictDistressResponse)
async def predict_distress(
    payload: PredictDistressRequest,
    request: Request,
) -> PredictDistressResponse:
    """Serve live LightGBM + TreeSHAP distress scoring with bilingual EN/ID explanations."""
    inference: DistressInferenceService = request.app.state.inference
    repo: ApiRepositoryProtocol = request.app.state.repo

    normalized_ticker = (
        normalize_ticker_symbol(payload.ticker)
        if payload.ticker and payload.ticker.strip()
        else None
    )

    feature_dict: dict[str, Any] = {}
    if payload.features is not None:
        feature_dict = payload.features.model_dump()
    elif normalized_ticker is not None:
        profile_row = await repo.get_ticker_profile_and_latest(normalized_ticker)
        if profile_row is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Ticker '{normalized_ticker}' not found",
            )
        fin_rows = await repo.get_quarterly_financials(normalized_ticker, limit=1)
        latest_fin = fin_rows[-1] if fin_rows else None
        raw_ref = (
            latest_fin.get("filing_date")
            if latest_fin is not None and latest_fin.get("filing_date") is not None
            else profile_row.get("as_of_date")
        )
        ref_date = raw_ref if isinstance(raw_ref, date) else None
        inference_ctx = await repo.get_online_inference_context(
            normalized_ticker,
            as_of_date=ref_date,
        )
        feature_dict = _derive_features_from_db(profile_row, latest_fin, inference_ctx)

    result = await inference.predict(
        feature_dict,
        ticker=normalized_ticker,
        top_k=payload.top_k,
    )
    return PredictDistressResponse(
        ticker=result.ticker,
        distress_prob=result.distress_prob,
        risk_tier=result.risk_tier,
        base_value=result.base_value,
        shap_top3_en=result.shap_top3_en,
        shap_top3_id=result.shap_top3_id,
        model_version=result.model_version,
        model_source=result.model_source,
        inference_ms=result.inference_ms,
        banking_sector_adjusted=result.banking_sector_adjusted,
    )
