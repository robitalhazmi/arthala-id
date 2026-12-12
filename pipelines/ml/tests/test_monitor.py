"""Offline unit & integration tests for Evidently AI drift monitor (Task 2.5)."""

from __future__ import annotations

import io
import json
from datetime import date
from pathlib import Path
from typing import Any

import httpx
import pandas as pd
import psycopg
import pytest
from botocore.exceptions import ClientError

from pipelines.ingestion.runner import PostgresPipelineRunStore
from pipelines.ml.labels import MODEL_FEATURE_COLUMNS
from pipelines.ml.monitor import (
    DRIFT_EXIT_CODE,
    PIPELINE_NAME_DRIFT_MONITOR,
    DriftMonitorRunner,
    DriftMonitorSettings,
    GitHubDriftIssueClient,
    build_drift_report_s3_keys,
    run_evidently_drift_check,
    split_reference_and_current_features,
)
from pipelines.ml.monitor import (
    main as monitor_cli_main,
)
from pipelines.ml.train import build_offline_training_dataset


class _InMemoryS3:
    """In-memory S3 mock implementing ``get_object`` and ``put_object``."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.content_types: dict[tuple[str, str], str] = {}

    def put_object(
        self,
        *,
        Bucket: str,  # noqa: N803
        Key: str,  # noqa: N803
        Body: bytes,  # noqa: N803
        ContentType: str = "application/octet-stream",  # noqa: N803
    ) -> dict[str, Any]:
        self.objects[(Bucket, Key)] = bytes(Body)
        self.content_types[(Bucket, Key)] = ContentType
        return {"ResponseMetadata": {"HTTPStatusCode": 200}}

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:  # noqa: N803
        pair = (Bucket, Key)
        if pair not in self.objects:
            raise ClientError(
                {"Error": {"Code": "NoSuchKey", "Message": f"Key not found: {Key}"}},
                "GetObject",
            )
        return {"Body": io.BytesIO(self.objects[pair])}


class _FakeDriftRunStore:
    """In-memory ``DriftRunStoreProtocol`` capturing ``drift_detected`` flags."""

    def __init__(self) -> None:
        self.runs: list[dict[str, Any]] = []

    def start_run(self, pipeline_name: str) -> str:
        run_id = f"drift-run-{len(self.runs) + 1}"
        self.runs.append(
            {
                "run_id": run_id,
                "pipeline_name": pipeline_name,
                "status": "RUNNING",
                "drift_detected": False,
            }
        )
        return run_id

    def finish_run(
        self,
        run_id: str,
        *,
        status: str,
        rows_processed: int,
        rows_quarantined: int,
        watermark_value: str | None,
        drift_detected: bool = False,
    ) -> None:
        for rec in self.runs:
            if rec["run_id"] == run_id:
                rec.update(
                    {
                        "status": status,
                        "rows_processed": rows_processed,
                        "rows_quarantined": rows_quarantined,
                        "watermark_value": watermark_value,
                        "drift_detected": drift_detected,
                    }
                )
                return


def _inject_severe_macro_drift(df: pd.DataFrame) -> pd.DataFrame:
    """Apply an extreme macro-economic shock across 12+ distress features."""
    shocked = df.copy()
    shocked["altman_z_score"] = shocked["altman_z_score"] - 6.5
    shocked["beneish_m_score"] = shocked["beneish_m_score"] + 3.8
    shocked["accruals_ratio"] = shocked["accruals_ratio"] + 0.55
    shocked["short_term_debt_pressure"] = shocked["short_term_debt_pressure"] + 25.0
    shocked["roe_pct"] = shocked["roe_pct"] - 55.0
    shocked["der"] = shocked["der"] + 9.0
    shocked["leverage_assets_ratio"] = 0.99
    shocked["equity_to_assets_ratio"] = 0.01
    shocked["rev_growth_yoy_pct"] = shocked["rev_growth_yoy_pct"] - 60.0
    shocked["net_inc_growth_yoy_pct"] = shocked["net_inc_growth_yoy_pct"] - 95.0
    shocked["annualized_eps"] = shocked["annualized_eps"] - 450.0
    shocked["per_ttm"] = -25.0
    shocked["pbv"] = -4.0
    shocked["dividend_yield_pct"] = 0.0
    return shocked


def test_split_reference_and_current_features_zero_overlap() -> None:
    """Verify strict chronological quarter splitting with zero overlap."""
    labeled_df, _summary = build_offline_training_dataset(horizon_days=365)
    ref_df, cur_df = split_reference_and_current_features(labeled_df, current_quarters=1)

    assert len(cur_df) == 16
    assert len(ref_df) == len(labeled_df) - 16
    assert pd.to_datetime(ref_df["filing_date"]).max() < pd.to_datetime(cur_df["filing_date"]).min()

    # Reject single-quarter datasets that cannot form both reference and current windows
    with pytest.raises(ValueError, match="at least 2 distinct fiscal quarters"):
        split_reference_and_current_features(cur_df, current_quarters=1)


def test_evidently_drift_check_stable_vs_macro_shock() -> None:
    """Verify Evidently detects no drift on stable data and flags breach under macro shock."""
    labeled_df, _summary = build_offline_training_dataset(horizon_days=365)
    ref_df, cur_df = split_reference_and_current_features(labeled_df, current_quarters=1)

    stable_report, stable_html, stable_raw_json = run_evidently_drift_check(
        ref_df,
        cur_df,
        feature_columns=MODEL_FEATURE_COLUMNS,
        drift_share_threshold=0.30,
    )
    assert stable_report.drift_detected is False
    assert stable_report.features_evaluated == len(MODEL_FEATURE_COLUMNS)
    assert stable_report.drifted_features_share < 0.30
    assert "<html" in stable_html.lower()
    assert "metrics" in json.loads(stable_raw_json)

    # Inject severe macro shock -> must breach drift threshold
    shocked_cur = _inject_severe_macro_drift(cur_df)
    drift_report, drift_html, _ = run_evidently_drift_check(
        ref_df,
        shocked_cur,
        feature_columns=MODEL_FEATURE_COLUMNS,
        drift_share_threshold=0.30,
    )
    assert drift_report.drift_detected is True
    assert drift_report.drifted_features_share >= 0.30
    assert drift_report.drifted_features_count >= 7
    assert "altman_z_score" in drift_report.drifted_features
    assert "accruals_ratio" in drift_report.drifted_features
    assert "<html" in drift_html.lower()


def test_drift_monitor_runner_r2_upload_neon_flag_and_github_dedup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify S3 HTML/JSON upload, pipeline_runs.drift_detected, and GitHub issue dedup."""
    labeled_df, _summary = build_offline_training_dataset(horizon_days=365)
    ref_df, cur_df = split_reference_and_current_features(labeled_df, current_quarters=1)
    shocked_cur = _inject_severe_macro_drift(cur_df)
    combined_features = pd.concat([ref_df, shocked_cur], ignore_index=True)

    # Pre-seed S3 with persisted Gold training baseline Parquet
    fake_s3 = _InMemoryS3()
    baseline_buf = io.BytesIO()
    ref_df.to_parquet(baseline_buf, index=False, engine="pyarrow")
    fake_s3.put_object(
        Bucket="arthala-lakehouse",
        Key="gold/train_distress_dataset/latest.parquet",
        Body=baseline_buf.getvalue(),
    )

    # Mock GitHub REST API via httpx.MockTransport
    created_issues: list[dict[str, Any]] = []
    post_count = 0

    def _gh_handler(request: httpx.Request) -> httpx.Response:
        nonlocal post_count
        if request.method == "GET" and request.url.path.endswith("/issues"):
            return httpx.Response(200, json=created_issues)
        if request.method == "POST" and request.url.path.endswith("/issues"):
            post_count += 1
            payload = json.loads(request.content.decode("utf-8"))
            issue_obj = {
                "number": 42,
                "html_url": "https://github.com/robitalhazmi/arthala-id/issues/42",
                "title": payload["title"],
                "body": payload["body"],
                "labels": payload.get("labels", []),
            }
            created_issues.append(issue_obj)
            return httpx.Response(201, json=issue_obj)
        return httpx.Response(404)

    mock_http = httpx.Client(transport=httpx.MockTransport(_gh_handler))
    gh_client = GitHubDriftIssueClient(
        token="ghp_test_token_12345",
        repository="robitalhazmi/arthala-id",
        http_client=mock_http,
    )

    class _StaticReader:
        def load_features(self) -> pd.DataFrame:
            return combined_features

    settings = DriftMonitorSettings(
        APP_ENV="local",
        R2_ENDPOINT_URL="http://localhost:9000",
        R2_BUCKET="arthala-lakehouse",
        DRIFT_SHARE_THRESHOLD=0.30,
        GITHUB_TOKEN="ghp_test_token_12345",
        GITHUB_REPOSITORY="robitalhazmi/arthala-id",
    )
    run_store = _FakeDriftRunStore()
    out_dir = tmp_path / "drift_out"

    runner = DriftMonitorRunner(
        settings=settings,
        feature_reader=_StaticReader(),
        run_store=run_store,
        s3_client=fake_s3,
        notifier=gh_client,
    )

    # First run: detects drift, uploads HTML+JSON to R2, updates pipeline_runs, opens Issue #42
    r1 = runner.run(
        reference_source="s3_training",
        upload_s3=True,
        output_dir=out_dir,
        open_github_issue=True,
    )
    assert r1.drift_detected is True
    assert r1.github_issue_number == 42
    assert r1.github_issue_url == "https://github.com/robitalhazmi/arthala-id/issues/42"
    assert post_count == 1
    assert "arthala-lakehouse" in (r1.html_report_s3_uri or "")
    assert "monitoring/drift/dt=2026-10-28/drift_report.html" in (r1.html_report_s3_uri or "")

    # Verify all 5 S3 objects uploaded with proper content types
    keys = build_drift_report_s3_keys(date(2026, 10, 28))
    for k in keys.values():
        assert ("arthala-lakehouse", k) in fake_s3.objects
    assert fake_s3.content_types[("arthala-lakehouse", keys["dated_html"])] == (
        "text/html; charset=utf-8"
    )
    assert (out_dir / "drift_report.html").exists()
    assert (out_dir / "drift_summary.json").exists()

    # Verify pipeline_runs recorded drift_detected=True
    assert run_store.runs[-1]["pipeline_name"] == PIPELINE_NAME_DRIFT_MONITOR
    assert run_store.runs[-1]["status"] == "SUCCESS"
    assert run_store.runs[-1]["drift_detected"] is True
    assert "drift=true" in str(run_store.runs[-1]["watermark_value"])

    # Verify GitHub issue body contains R2 report link & drifted feature table
    assert "altman_z_score" in created_issues[0]["body"]
    assert "monitoring/drift/dt=2026-10-28/drift_report.html" in created_issues[0]["body"]
    assert created_issues[0]["labels"] == ["ml-drift", "mlops"]

    # Second run on same date -> MUST deduplicate existing open issue (no second POST!)
    r2 = runner.run(
        reference_source="s3_training",
        upload_s3=True,
        open_github_issue=True,
    )
    assert r2.drift_detected is True
    assert r2.github_issue_number == 42
    assert post_count == 1

    # Verify PostgresPipelineRunStore passes `drift_detected=True` into SQL UPDATE
    sql_calls: list[tuple[str, Any]] = []

    class _FakeCur:
        def __enter__(self) -> _FakeCur:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def execute(self, sql: str, params: Any = None) -> None:
            sql_calls.append((sql, params))

    class _FakeConn:
        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def cursor(self) -> _FakeCur:
            return _FakeCur()

    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: _FakeConn())
    pg_store = PostgresPipelineRunStore("postgresql://arthala:password@localhost:5432/arthala")
    pg_store.finish_run(
        "run-drift-uuid",
        status="SUCCESS",
        rows_processed=16,
        rows_quarantined=10,
        watermark_value="2026-10-28|drift=true|share=0.667",
        drift_detected=True,
    )
    assert len(sql_calls) == 1
    assert "drift_detected = %s" in sql_calls[0][0]
    assert sql_calls[0][1][4] is True


def test_monitor_cli_offline_fail_on_drift_and_localhost_guardrails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify CLI offline execution, fail-on-drift exit code, and localhost safety guards."""
    out_dir = tmp_path / "cli_out"
    rc = monitor_cli_main(
        [
            "--env",
            "local",
            "--source",
            "fixtures",
            "--reference-source",
            "temporal",
            "--skip-db",
            "--output-dir",
            str(out_dir),
        ]
    )
    assert rc == 0
    assert (out_dir / "drift_report.html").exists()
    summary_payload = json.loads((out_dir / "drift_summary.json").read_text(encoding="utf-8"))
    assert summary_payload["drift_detected"] is False

    # Force low threshold + --fail-on-drift with monkeypatched shocked reader -> exits with code 2
    labeled_df, _ = build_offline_training_dataset(horizon_days=365)
    ref_df, cur_df = split_reference_and_current_features(labeled_df, current_quarters=1)
    shocked = pd.concat([ref_df, _inject_severe_macro_drift(cur_df)], ignore_index=True)

    class _ShockedReader:
        def load_features(self) -> pd.DataFrame:
            return shocked

    monkeypatch.setattr(
        "pipelines.ml.monitor.build_feature_source_reader",
        lambda *a, **kw: _ShockedReader(),
    )
    drift_rc = monitor_cli_main(
        [
            "--env",
            "local",
            "--source",
            "fixtures",
            "--reference-source",
            "temporal",
            "--skip-db",
            "--fail-on-drift",
        ]
    )
    assert drift_rc == DRIFT_EXIT_CODE

    # Local safety guardrail rejects non-localhost Postgres when DB writes enabled
    monkeypatch.setenv("DATABASE_URL", "postgresql://user:pass@ep-prod.aws.neon.tech/neondb")
    monkeypatch.setenv("DATABASE_URL_UNPOOLED", "")
    with pytest.raises(RuntimeError, match="non-local host"):
        monitor_cli_main(["--env", "local", "--source", "fixtures"])
