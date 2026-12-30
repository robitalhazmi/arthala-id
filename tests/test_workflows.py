"""Structural & guardrail tests for GitHub Actions workflows (Task 0.6 & Task 1.5)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]


def _load_workflow(filename: str) -> dict[Any, Any]:
    wf_path = REPO_ROOT / ".github" / "workflows" / filename
    assert wf_path.exists(), f"Missing GitHub Actions workflow: {wf_path}"
    loaded = yaml.safe_load(wf_path.read_text(encoding="utf-8"))
    assert isinstance(loaded, dict)
    return loaded


def _get_triggers(workflow: dict[Any, Any]) -> dict[str, Any]:
    # PyYAML (YAML 1.1) parses bare `on:` as boolean `True`.
    triggers = workflow.get("on") or workflow.get(True)
    assert isinstance(triggers, dict)
    return triggers


def test_etl_daily_workflow_schedule_dispatch_and_wap_stages() -> None:
    """Verify 18:30 WIB Mon-Fri schedule, workflow_dispatch, and Write-Audit-Publish order."""
    wf = _load_workflow("etl_daily.yml")
    assert wf["name"] == "etl-daily"
    assert wf["permissions"] == {"contents": "read"}

    # Never cancel an in-flight production ETL sync mid-write.
    concurrency = wf["concurrency"]
    assert concurrency["cancel-in-progress"] is False

    triggers = _get_triggers(wf)
    schedules = triggers["schedule"]
    assert isinstance(schedules, list) and len(schedules) == 1
    # 18:30 WIB (UTC+7) == 11:30 UTC Monday-Friday
    assert schedules[0]["cron"] == "30 11 * * 1-5"

    dispatch = triggers["workflow_dispatch"]
    inputs = dispatch["inputs"]
    assert inputs["mode"]["options"] == ["auto", "live", "fixtures"]
    assert "BBCA" in inputs["tickers"]["default"]
    assert inputs["ohlcv_lookback_days"]["default"] == "10"
    assert inputs["install_playwright"]["type"] == "boolean"

    job = wf["jobs"]["medallion-etl"]
    assert job["runs-on"] == "ubuntu-latest"

    job_env = job["env"]
    for secret_var in (
        "R2_ENDPOINT_URL",
        "R2_ACCESS_KEY_ID",
        "R2_SECRET_ACCESS_KEY",
        "R2_BUCKET",
        "R2_REGION",
        "DATABASE_URL",
        "DATABASE_URL_UNPOOLED",
    ):
        assert secret_var in job_env

    run_scripts = [str(step.get("run", "")) for step in job["steps"] if "run" in step]
    joined = "\n".join(run_scripts)

    idx_bronze = joined.find("python -m pipelines.ingestion.runner")
    idx_dbt_run = joined.find("dbt run --target prod")
    idx_dbt_test = joined.find("dbt test --target prod")
    idx_neon_sync = joined.find("python -m pipelines.ingestion.sync_neon")
    idx_ml_score = joined.find("python -m pipelines.ml.score")
    idx_div_score = joined.find("python -m pipelines.ml.dividend_safety")

    assert idx_bronze != -1
    assert "--ohlcv-lookback-days" in joined
    assert idx_dbt_run > idx_bronze
    assert idx_dbt_test > idx_dbt_run
    assert idx_neon_sync > idx_dbt_test
    assert idx_ml_score > idx_neon_sync
    assert idx_div_score > idx_ml_score
    assert "--group ml" in joined
    assert "--allow-missing-model" in joined


def test_ci_workflow_preserves_required_branch_protection_jobs() -> None:
    """Ensure required `main` branch protection jobs and Docker build checks stay intact."""
    wf = _load_workflow("ci.yml")
    expected_jobs = {
        "python-ci",
        "dbt-ci",
        "web-ci",
        "compose-validate",
        "docker-build",
        "gitleaks",
    }
    assert expected_jobs.issubset(set(wf["jobs"].keys()))

    docker_steps = wf["jobs"]["docker-build"]["steps"]
    docker_files = {
        str(step.get("with", {}).get("file", "")) for step in docker_steps if isinstance(step, dict)
    }
    assert "apps/api/Dockerfile" in docker_files
    assert "apps/worker/Dockerfile" in docker_files


def test_ml_retrain_workflow_triggers_security_and_mlops_stages() -> None:
    """Verify weekly cron, drift-alert triggers, public-repo issue guard, and MLOps stage order."""
    wf = _load_workflow("ml_retrain.yml")
    assert wf["name"] == "ml-retrain"
    assert wf["permissions"] == {"contents": "read", "issues": "write"}

    # Never cancel an in-flight model registry promotion or Neon batch score mid-write.
    concurrency = wf["concurrency"]
    assert concurrency["cancel-in-progress"] is False

    triggers = _get_triggers(wf)
    schedules = triggers["schedule"]
    assert isinstance(schedules, list) and len(schedules) == 1
    # Weekly Sunday 20:00 UTC = Monday 03:00 WIB
    assert schedules[0]["cron"] == "0 20 * * 0"

    issues_trigger = triggers["issues"]
    assert set(issues_trigger["types"]) == {"opened", "labeled"}

    repo_dispatch = triggers["repository_dispatch"]
    assert "ml-drift-detected" in repo_dispatch["types"]

    dispatch_inputs = triggers["workflow_dispatch"]["inputs"]
    assert dispatch_inputs["source"]["options"] == ["auto", "s3", "fixtures"]
    assert dispatch_inputs["dry_run_promote"]["type"] == "boolean"
    assert dispatch_inputs["skip_drift_check"]["type"] == "boolean"

    job = wf["jobs"]["ml-retrain"]
    assert job["runs-on"] == "ubuntu-latest"

    # Public-repo security guard: issues trigger must require `ml-drift` label + trusted actor.
    job_if = str(job.get("if", ""))
    assert "ml-drift" in job_if
    assert "github.event_name != 'issues'" in job_if

    job_env = job["env"]
    for secret_var in (
        "R2_ENDPOINT_URL",
        "R2_ACCESS_KEY_ID",
        "R2_SECRET_ACCESS_KEY",
        "R2_BUCKET",
        "R2_REGION",
        "DATABASE_URL",
        "DATABASE_URL_UNPOOLED",
        "GITHUB_TOKEN",
    ):
        assert secret_var in job_env

    run_scripts = [str(step.get("run", "")) for step in job["steps"] if "run" in step]
    joined = "\n".join(run_scripts)

    assert "--group ml" in joined
    idx_monitor = joined.find("python -m pipelines.ml.monitor")
    idx_labels = joined.find("python -m pipelines.ml.labels")
    idx_train = joined.find("python -m pipelines.ml.train")
    idx_promote = joined.find("python -m pipelines.ml.promote")
    idx_score = joined.find("python -m pipelines.ml.score")
    idx_dividend = joined.find("python -m pipelines.ml.dividend_safety")

    assert idx_monitor != -1
    assert idx_labels > idx_monitor
    assert idx_train > idx_labels
    assert idx_promote > idx_train
    assert idx_score > idx_promote
    assert idx_dividend > idx_score
    assert "--open-github-issue" in joined
    assert "--publish-bundle-s3" in joined
    assert "--upload-bundle-s3" in joined


def test_replay_demo_workflow_dispatch_and_aiven_kafka_guardrails() -> None:
    """Verify one-click workflow_dispatch recruiter demo, Aiven mTLS secrets, and producer CLI."""
    wf = _load_workflow("replay_demo.yml")
    assert wf["name"] == "replay-demo"
    assert wf["permissions"] == {"contents": "read"}
    assert wf["concurrency"]["cancel-in-progress"] is False

    triggers = _get_triggers(wf)
    assert "workflow_dispatch" in triggers
    inputs = triggers["workflow_dispatch"]["inputs"]
    assert "BBCA" in inputs["tickers"]["default"]
    assert inputs["source"]["options"] == ["auto", "s3", "fixtures"]
    assert inputs["inject_demo_anomaly"]["type"] == "boolean"

    job = wf["jobs"]["kafka-replay-demo"]
    assert job["runs-on"] == "ubuntu-latest"
    job_env = job["env"]
    for secret_var in (
        "KAFKA_BOOTSTRAP_SERVERS",
        "KAFKA_SSL_CA",
        "KAFKA_SSL_CERT",
        "KAFKA_SSL_KEY",
        "KAFKA_TOPIC_TICKS",
        "KAFKA_TOPIC_DISCLOSURES",
        "R2_ENDPOINT_URL",
        "DATABASE_URL",
    ):
        assert secret_var in job_env

    assert job_env["KAFKA_TOPIC_TICKS"] == "idx.ticks.raw"
    assert job_env["KAFKA_TOPIC_DISCLOSURES"] == "idx.disclosures.raw"

    run_scripts = [str(step.get("run", "")) for step in job["steps"] if "run" in step]
    joined = "\n".join(run_scripts)
    assert "python -m pipelines.replay.producer" in joined
    assert "--inject-demo-anomaly" in joined
