"""Startup-loaded LightGBM + SHAP online inference service for ``arthala-api``."""

from __future__ import annotations

import asyncio
import io
import time
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import boto3
import joblib
import lightgbm as lgb
import structlog
from botocore.config import Config as BotoConfig

from apps.api.app.core.config import ApiSettings
from apps.api.app.core.telemetry import (
    API_PREDICTION_LATENCY_SECONDS,
    API_PREDICTIONS_TOTAL,
    record_active_model_metric,
)
from apps.api.app.ml.shap_mapper import (
    DEFAULT_RISK_THRESHOLDS,
    MODEL_FEATURE_COLUMNS,
    OnlineShapExplainer,
    ShapDriverExplanation,
    heuristic_fallback_explain,
    validate_feature_columns,
)

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class OnlinePredictionResult:
    """Output of a single live ``POST /v1/predict/distress`` inference call."""

    ticker: str | None
    distress_prob: float
    risk_tier: Literal["SAFE", "WATCH", "HIGH_RISK"]
    base_value: float
    shap_top3_en: list[ShapDriverExplanation]
    shap_top3_id: list[ShapDriverExplanation]
    model_version: str
    model_source: Literal["local_bundle", "s3_bundle", "injected_model", "heuristic_fallback"]
    inference_ms: float
    banking_sector_adjusted: bool


class DistressInferenceService:
    """Loads the active LightGBM + SHAP bundle once at startup and serves async predictions."""

    def __init__(self, settings: ApiSettings) -> None:
        self._settings = settings
        self._explainer: OnlineShapExplainer | None = None
        self._model_version: str = "rule-baseline-v0"
        self._model_source: Literal[
            "local_bundle",
            "s3_bundle",
            "injected_model",
            "heuristic_fallback",
        ] = "heuristic_fallback"

    @property
    def is_ml_model_loaded(self) -> bool:
        """Return ``True`` when a real LightGBM model + ``TreeExplainer`` is active in memory."""
        return self._explainer is not None

    @property
    def model_version(self) -> str:
        """Return active loaded model version label."""
        return self._model_version

    @property
    def model_source(
        self,
    ) -> Literal["local_bundle", "s3_bundle", "injected_model", "heuristic_fallback"]:
        """Return origin of active loaded model."""
        return self._model_source

    def load_from_bundle_dict(
        self,
        raw_bundle: Mapping[str, Any],
        *,
        source: Literal["local_bundle", "s3_bundle", "injected_model"],
    ) -> None:
        """Validate and activate a loaded ``model_bundle.joblib`` mapping."""
        model = raw_bundle.get("model")
        if not isinstance(model, (lgb.LGBMClassifier, lgb.Booster)):
            raise TypeError(
                f"Expected LGBMClassifier or lgb.Booster in model bundle, got {type(model)}"
            )
        feature_cols = validate_feature_columns(
            raw_bundle.get("feature_columns", MODEL_FEATURE_COLUMNS)
        )
        raw_thresholds = raw_bundle.get("risk_thresholds")
        thresholds = (
            {str(k): float(v) for k, v in raw_thresholds.items()}
            if isinstance(raw_thresholds, Mapping)
            else dict(DEFAULT_RISK_THRESHOLDS)
        )
        version = str(
            raw_bundle.get("model_version") or f"{self._settings.mlflow_model_name}-prod"
        )[:50]

        self._explainer = OnlineShapExplainer(
            model,
            feature_columns=feature_cols,
            risk_thresholds=thresholds,
        )
        self._model_version = version
        self._model_source = source
        record_active_model_metric(model_version=version, model_source=source)
        logger.info(
            "api.ml_model_loaded",
            model_version=version,
            model_source=source,
            n_features=len(feature_cols),
        )

    def _try_load_s3_bundle(self) -> bool:
        key = (
            f"mlflow-artifacts/bundles/{self._settings.mlflow_model_name}"
            "/production/model_bundle.joblib"
        )
        cfg = BotoConfig(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=3,
            read_timeout=6,
            retries={"max_attempts": 1, "mode": "standard"},
        )
        client = boto3.client(
            "s3",
            endpoint_url=self._settings.r2_endpoint_url,
            aws_access_key_id=self._settings.r2_access_key_id,
            aws_secret_access_key=self._settings.r2_secret_access_key,
            region_name=self._settings.r2_region,
            config=cfg,
        )
        try:
            obj = client.get_object(Bucket=self._settings.r2_bucket, Key=key)
            loaded = joblib.load(io.BytesIO(obj["Body"].read()))
            if isinstance(loaded, Mapping):
                self.load_from_bundle_dict(loaded, source="s3_bundle")
                return True
        except Exception as exc:
            logger.info(
                "api.ml_s3_bundle_unavailable",
                bucket=self._settings.r2_bucket,
                key=key,
                error=str(exc),
            )
        return False

    def load_startup_sync(self) -> None:
        """Load the active production model once at startup (local path -> S3 -> fallback)."""
        local_raw = self._settings.api_model_bundle_path.strip()
        if local_raw:
            bundle_path = Path(local_raw)
            if bundle_path.exists():
                loaded = joblib.load(bundle_path)
                if isinstance(loaded, Mapping):
                    self.load_from_bundle_dict(loaded, source="local_bundle")
                    return
            logger.warning("api.ml_local_bundle_missing", path=str(bundle_path))

        if self._settings.api_load_model_from_s3 and self._try_load_s3_bundle():
            return

        self._explainer = None
        self._model_version = "rule-baseline-v0"
        self._model_source = "heuristic_fallback"
        record_active_model_metric(
            model_version=self._model_version,
            model_source=self._model_source,
        )
        logger.warning(
            "api.ml_using_heuristic_fallback",
            model_version=self._model_version,
        )

    async def load_startup(self) -> None:
        """Async startup hook loading model artifacts in a worker thread."""
        await asyncio.to_thread(self.load_startup_sync)

    def _predict_sync(
        self,
        features: Mapping[str, Any],
        *,
        ticker: str | None,
        top_k: int,
    ) -> OnlinePredictionResult:
        started = time.perf_counter()
        if self._explainer is not None:
            prob, tier, base_val, en_list, id_list = self._explainer.predict_and_explain(
                features,
                top_k=top_k,
            )
        else:
            prob, tier, base_val, en_list, id_list = heuristic_fallback_explain(
                features,
                top_k=top_k,
            )
        elapsed_s = time.perf_counter() - started
        API_PREDICTIONS_TOTAL.labels(risk_tier=tier, model_source=self._model_source).inc()
        API_PREDICTION_LATENCY_SECONDS.observe(elapsed_s)

        return OnlinePredictionResult(
            ticker=ticker,
            distress_prob=prob,
            risk_tier=tier,
            base_value=base_val,
            shap_top3_en=en_list,
            shap_top3_id=id_list,
            model_version=self._model_version,
            model_source=self._model_source,
            inference_ms=round(elapsed_s * 1000.0, 2),
            banking_sector_adjusted=bool(features.get("is_banking_sector") or False),
        )

    async def predict(
        self,
        features: Mapping[str, Any],
        *,
        ticker: str | None = None,
        top_k: int = 3,
    ) -> OnlinePredictionResult:
        """Run CPU-bound LightGBM + TreeSHAP inference off the async event loop."""
        return await asyncio.to_thread(
            self._predict_sync,
            features,
            ticker=ticker,
            top_k=top_k,
        )
