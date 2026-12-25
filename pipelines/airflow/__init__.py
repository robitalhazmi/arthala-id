"""Portable Apache Airflow DAG blueprints mirroring Arthala ID GitHub Actions orchestration."""

from __future__ import annotations

from pipelines.airflow.dag_specs import (
    ALL_DAG_SPECS,
    ETL_DAILY_DAG_SPEC,
    ML_RETRAIN_DAG_SPEC,
    AirflowDagSpec,
    AirflowTaskSpec,
)

__all__ = [
    "ALL_DAG_SPECS",
    "ETL_DAILY_DAG_SPEC",
    "ML_RETRAIN_DAG_SPEC",
    "AirflowDagSpec",
    "AirflowTaskSpec",
]
