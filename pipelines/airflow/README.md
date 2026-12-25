# Arthala ID — Portable Apache Airflow DAGs (`pipelines/airflow/`)

Enterprise Apache Airflow 2.10+ DAG mirrors for **Arthala ID** (*by Robit Al Hazmi*).

Live production runs these exact CLI modules on **GitHub Actions** (0 MiB VPS RAM, \$0/month). For enterprise environments running **Amazon MWAA, Google Cloud Composer, Astronomer, or KubernetesExecutor Airflow**, mount `pipelines/airflow/dags/` directly into `$AIRFLOW_HOME/dags/` with zero pipeline code changes.

## DAG Catalog (1:1 Parity with `.github/workflows/`)

| Airflow DAG | Schedule (UTC / WIB) | Mirrors Workflow | Task Graph |
|---|---|---|---|
| `arthala_etl_daily` | `30 11 * * 1-5` (Mon–Fri 18:30 WIB) | `.github/workflows/etl_daily.yml` | `bronze_ingestion >> dbt_silver_gold_run >> dbt_data_quality_test >> gold_to_neon_sync >> ml_daily_batch_score` |
| `arthala_ml_retrain` | `0 20 * * 0` (Sun 20:00 UTC / Mon 03:00 WIB) | `.github/workflows/ml_retrain.yml` | `evidently_drift_monitor >> build_causal_labels >> train_lightgbm_mlflow >> promote_staging_to_production >> refresh_neon_ml_scores` |

## Runtime Configuration

1. Set `ARTHALA_REPO_ROOT` (default `/opt/arthala-id`) pointing to the repository checkout with `uv` dependencies synced (`uv sync --frozen --group pipelines --group ml`).
2. Supply `R2_*`, `DATABASE_URL`, `DATABASE_URL_UNPOOLED`, `MLFLOW_*`, and `GITHUB_TOKEN` via Airflow Connections / Secrets Backend (AWS Secrets Manager, GCP Secret Manager, or HashiCorp Vault).
3. Both DAGs enforce `max_active_runs=1` and `catchup=False` to prevent overlapping writes against the Medallion Lakehouse or Neon Postgres.
