"""Apache Airflow 2.10+ DAG mirroring ``.github/workflows/ml_retrain.yml`` (Task 5.3).

Executes the full weekly & drift-triggered MLOps lifecycle (Evidently AI drift check ->
causal ground-truth labels -> LightGBM time-series CV training -> MLflow PR-AUC promotion
gate -> Neon batch scoring) with strict concurrency (``max_active_runs=1``).
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from typing import Any

from pipelines.airflow.dag_specs import ML_RETRAIN_DAG_SPEC

try:
    from airflow import DAG as _AIRFLOW_DAG
    from airflow.operators.bash import BashOperator as _AirflowBashOperator

    _AIRFLOW_AVAILABLE = True
except ImportError:  # pragma: no cover - verified via injected test stubs when Airflow is absent
    _AIRFLOW_DAG = None
    _AirflowBashOperator = None
    _AIRFLOW_AVAILABLE = False


def build_dag(
    *,
    dag_cls: Any = None,
    bash_operator_cls: Any = None,
    repo_root: str | None = None,
) -> Any:
    """Instantiate the ``arthala_ml_retrain`` Airflow DAG with MLOps promotion gating."""
    resolved_dag_cls = dag_cls or _AIRFLOW_DAG
    resolved_op_cls = bash_operator_cls or _AirflowBashOperator
    if resolved_dag_cls is None or resolved_op_cls is None:
        raise RuntimeError("apache-airflow is required to instantiate live Airflow DAGs")

    workdir = (repo_root or os.environ.get("ARTHALA_REPO_ROOT", "/opt/arthala-id")).strip()
    spec = ML_RETRAIN_DAG_SPEC

    default_args: dict[str, Any] = {
        "owner": "robitalhazmi",
        "depends_on_past": False,
        "email_on_failure": False,
        "email_on_retry": False,
        "retries": spec.default_retries,
        "retry_delay": timedelta(minutes=spec.default_retry_delay_minutes),
    }

    with resolved_dag_cls(
        dag_id=spec.dag_id,
        description=spec.description,
        schedule=spec.schedule,
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        catchup=spec.catchup,
        max_active_runs=spec.max_active_runs,
        tags=list(spec.tags),
        default_args=default_args,
        params={
            "source": "auto",
            "horizon_days": "365",
            "n_estimators": "150",
            "drift_share": "0.30",
            "min_improvement": "0.0",
        },
        doc_md=__doc__,
    ) as dag_instance:
        operators: dict[str, Any] = {}
        for task in spec.tasks:
            operators[task.task_id] = resolved_op_cls(
                task_id=task.task_id,
                bash_command=f"cd {workdir} && {task.bash_command}",
                retries=task.retries,
                retry_delay=timedelta(minutes=task.retry_delay_minutes),
                execution_timeout=timedelta(minutes=task.execution_timeout_minutes),
            )

        for upstream, downstream in spec.dependencies:
            _ = operators[upstream] >> operators[downstream]

    return dag_instance


if _AIRFLOW_AVAILABLE:  # pragma: no cover - Airflow DagBag entrypoint
    dag = build_dag()
