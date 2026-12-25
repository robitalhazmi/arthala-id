"""Offline validation & parity tests for Enterprise Infrastructure Showcase (Task 5.3).

Validates:
- Terraform IaC (`infra/terraform/`) for Cloudflare R2, Neon Postgres, and Aiven Kafka.
- Helm v2 chart & k3s Kustomize manifests (`infra/k8s/`) with HPA, PDB, ResourceQuota,
  and non-root UID 10001 security contexts.
- Portable Apache Airflow DAGs (`pipelines/airflow/`) maintaining 1:1 schedule and
  Write-Audit-Publish / MLOps stage parity with `.github/workflows/`.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from pipelines.airflow.dag_specs import (
    ALL_DAG_SPECS,
    ETL_DAILY_DAG_SPEC,
    ML_RETRAIN_DAG_SPEC,
    AirflowDagSpec,
    AirflowTaskSpec,
)
from pipelines.airflow.dags.arthala_etl_daily_dag import build_dag as build_etl_dag
from pipelines.airflow.dags.arthala_ml_retrain_dag import build_dag as build_ml_dag

REPO_ROOT = Path(__file__).resolve().parents[1]
TF_DIR = REPO_ROOT / "infra" / "terraform"
K8S_DIR = REPO_ROOT / "infra" / "k8s"
HELM_DIR = K8S_DIR / "helm" / "arthala-id"
K3S_DIR = K8S_DIR / "k3s"
WORKFLOWS_DIR = REPO_ROOT / ".github" / "workflows"


def test_terraform_stack_documents_r2_neon_and_aiven_with_sensitive_secrets() -> None:
    """Verify Terraform HCL providers, resources, 4 Kafka topics, and sensitive token flags."""
    required_files = (
        "versions.tf",
        "variables.tf",
        "r2.tf",
        "neon.tf",
        "aiven.tf",
        "outputs.tf",
        "terraform.tfvars.example",
        "README.md",
    )
    for filename in required_files:
        assert (TF_DIR / filename).exists(), f"Missing Terraform file: {filename}"

    combined_tf = "\n".join(
        (TF_DIR / name).read_text(encoding="utf-8")
        for name in ("versions.tf", "variables.tf", "r2.tf", "neon.tf", "aiven.tf", "outputs.tf")
    )
    assert combined_tf.count("{") == combined_tf.count("}")

    for provider in ("cloudflare/cloudflare", "kislerdm/neon", "aiven/aiven"):
        assert provider in combined_tf

    for resource in (
        'resource "cloudflare_r2_bucket" "lakehouse"',
        'resource "neon_project" "arthala"',
        'resource "neon_branch" "staging"',
        'resource "neon_database" "arthala"',
        'resource "aiven_kafka" "arthala"',
        'resource "aiven_kafka_topic" "arthala_topics"',
    ):
        assert resource in combined_tf

    # All 4 Arthala Kafka topics must be declared
    variables_tf = (TF_DIR / "variables.tf").read_text(encoding="utf-8")
    for topic in (
        "idx.ticks.raw",
        "idx.disclosures.raw",
        "alerts.dispatch",
        "user.subscription.updated",
    ):
        assert f'"{topic}"' in variables_tf

    # Every API token / key variable must be marked sensitive = true
    assert variables_tf.count("sensitive   = true") >= 3

    # Example tfvars must never carry secret values
    example_vars = (TF_DIR / "terraform.tfvars.example").read_text(encoding="utf-8")
    for forbidden_key in ("cloudflare_api_token", "neon_api_key", "aiven_api_token"):
        assert f"{forbidden_key} =" not in example_vars


def test_k8s_helm_chart_and_k3s_manifests_enforce_hpa_quotas_and_security() -> None:
    """Validate Helm chart defaults, template syntax balance, and k3s Kustomize YAML specs."""
    assert (K8S_DIR / "README.md").exists()

    chart: dict[str, Any] = yaml.safe_load((HELM_DIR / "Chart.yaml").read_text(encoding="utf-8"))
    assert chart["apiVersion"] == "v2"
    assert chart["name"] == "arthala-id"

    values: dict[str, Any] = yaml.safe_load((HELM_DIR / "values.yaml").read_text(encoding="utf-8"))
    assert values["api"]["resources"]["limits"]["memory"] == "450Mi"
    assert values["worker"]["resources"]["limits"]["memory"] == "250Mi"
    assert values["api"]["autoscaling"]["enabled"] is True
    assert values["api"]["autoscaling"]["maxReplicas"] >= 3
    assert values["worker"]["autoscaling"]["enabled"] is True
    # Kafka topics have 2 partitions -> worker HPA must not exceed partition count
    assert values["worker"]["autoscaling"]["maxReplicas"] == 2
    assert values["namespace"]["createQuota"] is True

    expected_templates = (
        "_helpers.tpl",
        "namespace-quota.yaml",
        "api-deployment.yaml",
        "api-service.yaml",
        "api-hpa.yaml",
        "api-pdb.yaml",
        "worker-deployment.yaml",
        "worker-service.yaml",
        "worker-hpa.yaml",
        "ingress.yaml",
    )
    for tpl in expected_templates:
        text = (HELM_DIR / "templates" / tpl).read_text(encoding="utf-8")
        assert text.count("{{") == text.count("}}"), f"Unbalanced Go template braces in {tpl}"

    # Parse all vanilla k3s Kustomize YAML documents
    kustomization: dict[str, Any] = yaml.safe_load(
        (K3S_DIR / "kustomization.yaml").read_text(encoding="utf-8")
    )
    assert kustomization["kind"] == "Kustomization"

    docs_by_kind: dict[str, list[dict[str, Any]]] = {}
    for res_file in kustomization["resources"]:
        raw_docs = list(yaml.safe_load_all((K3S_DIR / res_file).read_text(encoding="utf-8")))
        for doc in raw_docs:
            assert isinstance(doc, dict)
            docs_by_kind.setdefault(str(doc["kind"]), []).append(doc)

    assert len(docs_by_kind.get("Namespace", [])) == 1
    assert len(docs_by_kind.get("ResourceQuota", [])) == 1
    assert len(docs_by_kind.get("LimitRange", [])) == 1
    assert len(docs_by_kind.get("PodDisruptionBudget", [])) == 1
    assert len(docs_by_kind.get("Ingress", [])) == 1

    # Verify Deployments enforce non-root UID 10001, dropped Linux capabilities, & memory caps
    deployments = {d["metadata"]["name"]: d for d in docs_by_kind["Deployment"]}
    assert set(deployments.keys()) == {"arthala-api", "arthala-worker"}
    for name, expected_mem in (("arthala-api", "450Mi"), ("arthala-worker", "250Mi")):
        pod_spec = deployments[name]["spec"]["template"]["spec"]
        assert pod_spec["automountServiceAccountToken"] is False
        assert pod_spec["securityContext"]["runAsNonRoot"] is True
        assert pod_spec["securityContext"]["runAsUser"] == 10001
        container = pod_spec["containers"][0]
        assert container["resources"]["limits"]["memory"] == expected_mem
        assert container["securityContext"]["allowPrivilegeEscalation"] is False
        assert "ALL" in container["securityContext"]["capabilities"]["drop"]

    # Verify both HPAs use autoscaling/v2 with CPU + memory targets
    hpas = {h["metadata"]["name"]: h for h in docs_by_kind["HorizontalPodAutoscaler"]}
    assert set(hpas.keys()) == {"arthala-api-hpa", "arthala-worker-hpa"}
    for hpa in hpas.values():
        assert hpa["apiVersion"] == "autoscaling/v2"
        metric_names = {m["resource"]["name"] for m in hpa["spec"]["metrics"]}
        assert metric_names == {"cpu", "memory"}
    assert hpas["arthala-worker-hpa"]["spec"]["maxReplicas"] == 2


def test_airflow_dags_mirror_github_actions_schedules_and_task_graphs() -> None:
    """Verify DAG acyclicity, GitHub Actions 1:1 schedule/stage parity, & Airflow DAG builders."""
    assert (REPO_ROOT / "pipelines" / "airflow" / "README.md").exists()

    # 1. All production DAG specs must be acyclic & enforce max_active_runs=1, catchup=False
    for spec in ALL_DAG_SPECS:
        order = spec.topological_order()
        assert len(order) == len(spec.tasks)
        assert spec.max_active_runs == 1
        assert spec.catchup is False

    # Cycle & unknown-task detection guardrails
    cyclic = AirflowDagSpec(
        dag_id="cyclic_test",
        schedule="@daily",
        description="invalid",
        tags=(),
        tasks=(
            AirflowTaskSpec(task_id="a", bash_command="echo a", description="a"),
            AirflowTaskSpec(task_id="b", bash_command="echo b", description="b"),
        ),
        dependencies=(("a", "b"), ("b", "a")),
    )
    with pytest.raises(ValueError, match="cycle"):
        cyclic.topological_order()

    bad_ref = AirflowDagSpec(
        dag_id="bad_ref_test",
        schedule="@daily",
        description="invalid",
        tags=(),
        tasks=(AirflowTaskSpec(task_id="a", bash_command="echo a", description="a"),),
        dependencies=(("a", "missing"),),
    )
    with pytest.raises(ValueError, match="unknown downstream"):
        bad_ref.topological_order()

    # 2. Verify exact cron schedule parity with .github/workflows/{etl_daily,ml_retrain}.yml
    etl_wf = yaml.safe_load((WORKFLOWS_DIR / "etl_daily.yml").read_text(encoding="utf-8"))
    ml_wf = yaml.safe_load((WORKFLOWS_DIR / "ml_retrain.yml").read_text(encoding="utf-8"))
    etl_triggers = etl_wf.get("on") or etl_wf.get(True)
    ml_triggers = ml_wf.get("on") or ml_wf.get(True)

    assert ETL_DAILY_DAG_SPEC.schedule == etl_triggers["schedule"][0]["cron"]
    assert ML_RETRAIN_DAG_SPEC.schedule == ml_triggers["schedule"][0]["cron"]

    # 3. Execute actual Airflow DAG builder modules with lightweight stub DAG & BashOperator
    class _StubBashOperator:
        def __init__(self, *, task_id: str, bash_command: str, **kwargs: Any) -> None:
            self.task_id = task_id
            self.bash_command = bash_command
            self.kwargs = kwargs
            self.downstream: list[str] = []

        def __rshift__(self, other: _StubBashOperator) -> _StubBashOperator:
            self.downstream.append(other.task_id)
            return other

    class _StubDAG:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs
            self.operators: dict[str, _StubBashOperator] = {}

        def __enter__(self) -> _StubDAG:
            return self

        def __exit__(self, *args: object) -> None:
            return None

    def _recording_op_factory(registry: dict[str, _StubBashOperator]) -> Any:
        def _factory(**kwargs: Any) -> _StubBashOperator:
            op = _StubBashOperator(**kwargs)
            registry[op.task_id] = op
            return op

        return _factory

    etl_ops: dict[str, _StubBashOperator] = {}
    etl_dag = build_etl_dag(
        dag_cls=_StubDAG,
        bash_operator_cls=_recording_op_factory(etl_ops),
        repo_root="/opt/arthala-id",
    )
    assert etl_dag.kwargs["dag_id"] == "arthala_etl_daily"
    assert etl_dag.kwargs["schedule"] == "30 11 * * 1-5"
    assert etl_dag.kwargs["catchup"] is False
    assert etl_dag.kwargs["max_active_runs"] == 1
    assert etl_ops["bronze_ingestion"].downstream == ["dbt_silver_gold_run"]
    assert etl_ops["dbt_silver_gold_run"].downstream == ["dbt_data_quality_test"]
    assert etl_ops["dbt_data_quality_test"].downstream == ["gold_to_neon_sync"]
    assert etl_ops["gold_to_neon_sync"].downstream == ["ml_daily_batch_score"]
    assert "pipelines.ingestion.sync_neon" in etl_ops["gold_to_neon_sync"].bash_command

    ml_ops: dict[str, _StubBashOperator] = {}
    ml_dag = build_ml_dag(
        dag_cls=_StubDAG,
        bash_operator_cls=_recording_op_factory(ml_ops),
        repo_root="/opt/arthala-id",
    )
    assert ml_dag.kwargs["dag_id"] == "arthala_ml_retrain"
    assert ml_dag.kwargs["schedule"] == "0 20 * * 0"
    assert ml_dag.kwargs["catchup"] is False
    assert ml_dag.kwargs["max_active_runs"] == 1
    assert ml_ops["evidently_drift_monitor"].downstream == ["build_causal_labels"]
    assert ml_ops["build_causal_labels"].downstream == ["train_lightgbm_mlflow"]
    assert ml_ops["train_lightgbm_mlflow"].downstream == ["promote_staging_to_production"]
    assert ml_ops["promote_staging_to_production"].downstream == ["refresh_neon_ml_scores"]
    assert "pipelines.ml.promote" in ml_ops["promote_staging_to_production"].bash_command
