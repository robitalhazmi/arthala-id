"""Canonical Apache Airflow DAG specifications mirroring GitHub Actions workflows (Task 5.3).

Keeping the declarative task graph, cron schedules, retry budgets, and CLI commands in
pure Python dataclasses lets CI verify 1:1 parity with ``.github/workflows/etl_daily.yml``
and ``.github/workflows/ml_retrain.yml`` without installing heavy ``apache-airflow``
runtime packages into the lean development or VPS environments.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class AirflowTaskSpec:
    """Declarative specification for a single idempotent Airflow task."""

    task_id: str
    bash_command: str
    description: str
    retries: int = 2
    retry_delay_minutes: int = 5
    execution_timeout_minutes: int = 20


@dataclass(frozen=True, slots=True)
class AirflowDagSpec:
    """Declarative specification for a portable Apache Airflow DAG."""

    dag_id: str
    schedule: str
    description: str
    tags: tuple[str, ...]
    tasks: tuple[AirflowTaskSpec, ...]
    dependencies: tuple[tuple[str, str], ...]
    max_active_runs: int = 1
    catchup: bool = False
    default_retries: int = 2
    default_retry_delay_minutes: int = 5

    def task_map(self) -> dict[str, AirflowTaskSpec]:
        """Return tasks keyed by ``task_id``."""
        return {task.task_id: task for task in self.tasks}

    def topological_order(self) -> list[str]:
        """Return a valid topological task order or raise ``ValueError`` on cycles/unknown tasks."""
        known = self.task_map()
        indegree: dict[str, int] = {task.task_id: 0 for task in self.tasks}
        adjacency: dict[str, list[str]] = {task.task_id: [] for task in self.tasks}

        for upstream, downstream in self.dependencies:
            if upstream not in known:
                raise ValueError(f"DAG '{self.dag_id}' references unknown upstream '{upstream}'")
            if downstream not in known:
                msg = f"DAG '{self.dag_id}' references unknown downstream '{downstream}'"
                raise ValueError(msg)
            adjacency[upstream].append(downstream)
            indegree[downstream] += 1

        queue: deque[str] = deque(
            task.task_id for task in self.tasks if indegree[task.task_id] == 0
        )
        ordered: list[str] = []
        while queue:
            current = queue.popleft()
            ordered.append(current)
            for nxt in adjacency[current]:
                indegree[nxt] -= 1
                if indegree[nxt] == 0:
                    queue.append(nxt)

        if len(ordered) != len(self.tasks):
            raise ValueError(f"DAG '{self.dag_id}' contains a dependency cycle")
        return ordered


ETL_DAILY_DAG_SPEC = AirflowDagSpec(
    dag_id="arthala_etl_daily",
    # Mon-Fri 18:30 WIB (Asia/Jakarta, UTC+7) == 11:30 UTC (matches .github/workflows/etl_daily.yml)
    schedule="30 11 * * 1-5",
    description=(
        "Arthala ID post-close IDX Medallion ETL (Write-Audit-Publish): "
        "Bronze ingestion + Pandera Quarantine/DLQ -> dbt-duckdb Silver/Gold -> "
        "dbt data-quality gate -> Neon Postgres serving sync -> daily batch ML scoring."
    ),
    tags=("arthala-id", "etl", "medallion", "dbt-duckdb", "idx"),
    tasks=(
        AirflowTaskSpec(
            task_id="bronze_ingestion",
            bash_command=(
                "uv run python -m pipelines.ingestion.runner "
                "--env prod "
                "--mode {{ params.mode }} "
                "--tickers {{ params.tickers }}"
            ),
            description=(
                "Scrape IDX/yfinance sources, validate Pandera contracts, and quarantine bad rows."
            ),
            retries=2,
            retry_delay_minutes=5,
            execution_timeout_minutes=15,
        ),
        AirflowTaskSpec(
            task_id="dbt_silver_gold_run",
            bash_command="cd pipelines/dbt && uv run dbt run --target prod",
            description=(
                "Transform Bronze Parquet into Silver tables & Gold forensic feature stores."
            ),
            retries=1,
            retry_delay_minutes=3,
            execution_timeout_minutes=15,
        ),
        AirflowTaskSpec(
            task_id="dbt_data_quality_test",
            bash_command="cd pipelines/dbt && uv run dbt test --target prod",
            description="Write-Audit-Publish gate: block Neon sync if any dbt test fails.",
            retries=0,
            retry_delay_minutes=1,
            execution_timeout_minutes=10,
        ),
        AirflowTaskSpec(
            task_id="gold_to_neon_sync",
            bash_command="uv run python -m pipelines.ingestion.sync_neon --env prod --source auto",
            description=(
                "Idempotent bulk upsert from Gold Lakehouse to Neon Postgres serving tables."
            ),
            retries=2,
            retry_delay_minutes=3,
            execution_timeout_minutes=10,
        ),
        AirflowTaskSpec(
            task_id="ml_daily_batch_score",
            bash_command=(
                "uv run python -m pipelines.ml.score "
                "--env prod "
                "--source auto "
                "--model-source auto "
                "--write-predictions-s3 "
                "--allow-missing-model"
            ),
            description=(
                "Score latest IDX issuers with @production LightGBM + bilingual SHAP drivers."
            ),
            retries=1,
            retry_delay_minutes=5,
            execution_timeout_minutes=15,
        ),
    ),
    dependencies=(
        ("bronze_ingestion", "dbt_silver_gold_run"),
        ("dbt_silver_gold_run", "dbt_data_quality_test"),
        ("dbt_data_quality_test", "gold_to_neon_sync"),
        ("gold_to_neon_sync", "ml_daily_batch_score"),
    ),
)

ML_RETRAIN_DAG_SPEC = AirflowDagSpec(
    dag_id="arthala_ml_retrain",
    # Weekly Sunday 20:00 UTC == Monday 03:00 WIB (matches .github/workflows/ml_retrain.yml)
    schedule="0 20 * * 0",
    description=(
        "Arthala ID weekly & drift-triggered MLOps pipeline: Evidently AI quarterly drift -> "
        "causal ground-truth labels -> time-series CV LightGBM + MLflow @staging -> "
        "PR-AUC promotion gate -> Neon mart_screener_latest refresh."
    ),
    tags=("arthala-id", "mlops", "lightgbm", "mlflow", "evidently"),
    tasks=(
        AirflowTaskSpec(
            task_id="evidently_drift_monitor",
            bash_command=(
                "uv run python -m pipelines.ml.monitor "
                "--env prod "
                "--source {{ params.source }} "
                "--reference-source auto "
                "--drift-share {{ params.drift_share }} "
                "--upload-s3 "
                "--output-dir artifacts/drift "
                "--open-github-issue"
            ),
            description="Run Evidently AI feature drift report, upload to R2/B2, alert on breach.",
            retries=1,
            retry_delay_minutes=5,
            execution_timeout_minutes=15,
        ),
        AirflowTaskSpec(
            task_id="build_causal_labels",
            bash_command=(
                "uv run python -m pipelines.ml.labels "
                "--env prod "
                "--source {{ params.source }} "
                "--horizon-days {{ params.horizon_days }} "
                "--upload-s3"
            ),
            description="Construct leakage-free ground-truth IDX distress training snapshots.",
            retries=1,
            retry_delay_minutes=5,
            execution_timeout_minutes=15,
        ),
        AirflowTaskSpec(
            task_id="train_lightgbm_mlflow",
            bash_command=(
                "uv run python -m pipelines.ml.train "
                "--env prod "
                "--source {{ params.source }} "
                "--horizon-days {{ params.horizon_days }} "
                "--n-estimators {{ params.n_estimators }} "
                "--upload-bundle-s3"
            ),
            description="Train LightGBM with time-series CV and register @staging in MLflow.",
            retries=1,
            retry_delay_minutes=5,
            execution_timeout_minutes=25,
        ),
        AirflowTaskSpec(
            task_id="promote_staging_to_production",
            bash_command=(
                "uv run python -m pipelines.ml.promote "
                "--env prod "
                "--min-improvement {{ params.min_improvement }} "
                "--publish-bundle-s3"
            ),
            description=(
                "Promote @staging -> @production only when candidate PR-AUC beats baseline."
            ),
            retries=0,
            retry_delay_minutes=2,
            execution_timeout_minutes=10,
        ),
        AirflowTaskSpec(
            task_id="refresh_neon_ml_scores",
            bash_command=(
                "uv run python -m pipelines.ml.score "
                "--env prod "
                "--source {{ params.source }} "
                "--model-source auto "
                "--write-predictions-s3 "
                "--allow-missing-model"
            ),
            description="Batch-score Neon mart_screener_latest with the active @production bundle.",
            retries=1,
            retry_delay_minutes=5,
            execution_timeout_minutes=15,
        ),
    ),
    dependencies=(
        ("evidently_drift_monitor", "build_causal_labels"),
        ("build_causal_labels", "train_lightgbm_mlflow"),
        ("train_lightgbm_mlflow", "promote_staging_to_production"),
        ("promote_staging_to_production", "refresh_neon_ml_scores"),
    ),
)

ALL_DAG_SPECS: tuple[AirflowDagSpec, ...] = (
    ETL_DAILY_DAG_SPEC,
    ML_RETRAIN_DAG_SPEC,
)
