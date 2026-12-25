"""Unit & parity tests for Grafana Cloud Observability (Task 5.2).

Validates:
- Zero-privilege Linux cgroup v2/v1 container memory collectors (API & Worker).
- Periodic Kafka consumer lag computation & rebalance cleanup in ``arthala-worker``.
- Grafana Alloy ``config.alloy`` structure, cardinality filters, and secret hygiene.
- 1-page Grafana SRE dashboard JSON schema and strict metric-to-Alloy allowlist parity.
"""

from __future__ import annotations

import asyncio
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from prometheus_client import CollectorRegistry

from apps.api.app.core.telemetry import (
    read_cgroup_memory_snapshot,
    register_container_memory_collector,
)
from apps.worker.worker.anomaly_rules import AlertRuleEngine
from apps.worker.worker.config import WorkerSettings
from apps.worker.worker.kafka_consumer import (
    WORKER_KAFKA_CONSUMER_LAG,
    WORKER_KAFKA_CONSUMER_LAG_TOTAL,
    WORKER_KAFKA_HIGHWATER_OFFSET,
    KafkaAlertConsumer,
    WorkerEventProcessor,
    register_worker_container_memory_collector,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
ALLOY_CONFIG = REPO_ROOT / "infra" / "coolify" / "alloy" / "config.alloy"
SRE_DASHBOARD = REPO_ROOT / "infra" / "coolify" / "grafana" / "arthala-sre-dashboard.json"
GRAFANA_README = REPO_ROOT / "infra" / "coolify" / "grafana" / "README.md"


def test_cgroup_memory_collectors_parse_v2_v1_and_fallback_cleanly(tmp_path: Path) -> None:
    """Verify cgroup v2 (working set), v1, unlimited cap, RSS fallback, and idempotency."""
    # 1. Linux cgroup v2 (Docker on Ubuntu/Coolify) with inactive_file subtraction
    cg_v2 = tmp_path / "cgroup_v2"
    cg_v2.mkdir()
    (cg_v2 / "memory.current").write_text("250000000\n", encoding="utf-8")
    (cg_v2 / "memory.stat").write_text(
        "anon 180000000\ninactive_file 50000000\nactive_file 20000000\n",
        encoding="utf-8",
    )
    (cg_v2 / "memory.max").write_text("471859200\n", encoding="utf-8")  # 450 MiB

    usage, limit = read_cgroup_memory_snapshot(cg_v2)
    assert usage == 200_000_000
    assert limit == 471_859_200

    api_reg = CollectorRegistry()
    assert register_container_memory_collector("arthala-api", registry=api_reg, cgroup_root=cg_v2)
    # Second registration on the same registry is cleanly idempotent (no DuplicateTimeseries).
    assert not register_container_memory_collector(
        "arthala-api", registry=api_reg, cgroup_root=cg_v2
    )

    assert (
        api_reg.get_sample_value("arthala_container_memory_usage_bytes", {"service": "arthala-api"})
        == 200_000_000.0
    )
    assert (
        api_reg.get_sample_value("arthala_container_memory_limit_bytes", {"service": "arthala-api"})
        == 471_859_200.0
    )
    ratio = api_reg.get_sample_value(
        "arthala_container_memory_utilization_ratio", {"service": "arthala-api"}
    )
    assert ratio is not None and abs(ratio - (200_000_000 / 471_859_200)) < 1e-6

    # 2. Worker collector on cgroup v2 with `memory.max = max` (unlimited)
    cg_unlim = tmp_path / "cgroup_unlim"
    cg_unlim.mkdir()
    (cg_unlim / "memory.current").write_text("40000000\n", encoding="utf-8")
    (cg_unlim / "memory.max").write_text("max\n", encoding="utf-8")

    worker_reg = CollectorRegistry()
    assert register_worker_container_memory_collector(
        "arthala-worker", registry=worker_reg, cgroup_root=cg_unlim
    )
    assert not register_worker_container_memory_collector(
        "arthala-worker", registry=worker_reg, cgroup_root=cg_unlim
    )
    assert (
        worker_reg.get_sample_value(
            "arthala_container_memory_usage_bytes", {"service": "arthala-worker"}
        )
        == 40_000_000.0
    )
    assert (
        worker_reg.get_sample_value(
            "arthala_container_memory_limit_bytes", {"service": "arthala-worker"}
        )
        is None
    )

    # 3. Linux cgroup v1 fallback with finite limit
    cg_v1 = tmp_path / "cgroup_v1"
    (cg_v1 / "memory").mkdir(parents=True)
    (cg_v1 / "memory" / "memory.usage_in_bytes").write_text("90000000\n", encoding="utf-8")
    (cg_v1 / "memory" / "memory.limit_in_bytes").write_text("262144000\n", encoding="utf-8")

    v1_usage, v1_limit = read_cgroup_memory_snapshot(cg_v1)
    assert v1_usage == 90_000_000
    assert v1_limit == 262_144_000

    # 4. Local host fallback (no cgroup files): returns positive RSS and None limit
    empty_dir = tmp_path / "no_cgroup"
    empty_dir.mkdir()
    rss_usage, rss_limit = read_cgroup_memory_snapshot(empty_dir)
    assert rss_usage is not None and rss_usage > 0
    assert rss_limit is None


def test_worker_kafka_consumer_lag_sampling_and_rebalance_cleanup() -> None:
    """Verify ``refresh_consumer_lag`` computes exact per-partition lag & resets revoked/stopped."""

    @dataclass(frozen=True)
    class _FakeTP:
        topic: str
        partition: int

    class _FakeAioConsumer:
        def __init__(self) -> None:
            self._assigned: set[_FakeTP] = {
                _FakeTP("idx.ticks.raw", 0),
                _FakeTP("idx.ticks.raw", 1),
                _FakeTP("idx.disclosures.raw", 0),
            }
            self._ends: dict[_FakeTP, int] = {
                _FakeTP("idx.ticks.raw", 0): 120,
                _FakeTP("idx.ticks.raw", 1): 45,
                _FakeTP("idx.disclosures.raw", 0): 10,
            }
            self._positions: dict[_FakeTP, int] = {
                _FakeTP("idx.ticks.raw", 0): 100,  # lag 20
                _FakeTP("idx.ticks.raw", 1): 50,  # ahead/clamped -> lag 0
                _FakeTP("idx.disclosures.raw", 0): 7,  # lag 3
            }

        def assignment(self) -> set[_FakeTP]:
            return set(self._assigned)

        async def end_offsets(self, partitions: list[_FakeTP]) -> dict[_FakeTP, int]:
            return {tp: self._ends[tp] for tp in partitions}

        async def position(self, tp: _FakeTP) -> int:
            return self._positions[tp]

        async def stop(self) -> None:
            return None

    class _DummyRepo:
        async def list_watchlist_subscribers(self, ticker: str) -> list[dict[str, Any]]:
            return []

        async def get_user_by_id(self, user_id: str) -> dict[str, Any] | None:
            return None

    class _DummySender:
        async def send_message(self, chat_id: int, text: str) -> None:
            return None

    async def _run() -> None:
        settings = WorkerSettings(APP_ENV="local", WORKER_PUBLISH_ALERT_AUDIT=False)
        processor = WorkerEventProcessor(
            settings=settings,
            repo=_DummyRepo(),  # type: ignore[arg-type]
            rule_engine=AlertRuleEngine(),
            sender=_DummySender(),
        )
        consumer = KafkaAlertConsumer(
            settings=settings,
            processor=processor,
            lag_sample_interval_seconds=1.0,
        )
        fake = _FakeAioConsumer()
        consumer._consumer = fake

        lags = await consumer.refresh_consumer_lag()
        assert lags == {
            ("idx.disclosures.raw", 0): 3,
            ("idx.ticks.raw", 0): 20,
            ("idx.ticks.raw", 1): 0,
        }
        assert WORKER_KAFKA_CONSUMER_LAG_TOTAL._value.get() == 23.0
        assert (
            WORKER_KAFKA_CONSUMER_LAG.labels(topic="idx.ticks.raw", partition="0")._value.get()
            == 20.0
        )
        assert (
            WORKER_KAFKA_CONSUMER_LAG.labels(topic="idx.ticks.raw", partition="1")._value.get()
            == 0.0
        )
        assert (
            WORKER_KAFKA_HIGHWATER_OFFSET.labels(topic="idx.ticks.raw", partition="0")._value.get()
            == 120.0
        )

        # Simulate rebalance revoking idx.ticks.raw p0: stale partition lag must reset to 0.
        fake._assigned.remove(_FakeTP("idx.ticks.raw", 0))
        lags_after = await consumer.refresh_consumer_lag()
        assert ("idx.ticks.raw", 0) not in lags_after
        assert (
            WORKER_KAFKA_CONSUMER_LAG.labels(topic="idx.ticks.raw", partition="0")._value.get()
            == 0.0
        )
        assert WORKER_KAFKA_CONSUMER_LAG_TOTAL._value.get() == 3.0

        # Stopping the consumer resets aggregate and remaining partition lag to 0.
        await consumer.stop()
        assert WORKER_KAFKA_CONSUMER_LAG_TOTAL._value.get() == 0.0
        assert (
            WORKER_KAFKA_CONSUMER_LAG.labels(
                topic="idx.disclosures.raw", partition="0"
            )._value.get()
            == 0.0
        )

    asyncio.run(_run())


def test_alloy_config_and_grafana_sre_dashboard_have_full_metric_parity() -> None:
    """Verify Alloy config syntax/hygiene and ensure every SRE dashboard metric passes Alloy."""
    alloy_text = ALLOY_CONFIG.read_text(encoding="utf-8")
    assert GRAFANA_README.exists(), "Missing Grafana Cloud runbook README"

    # Balanced braces & required Grafana Alloy v1 components
    assert alloy_text.count("{") == alloy_text.count("}")
    for required_block in (
        'prometheus.scrape "arthala_services"',
        'prometheus.relabel "arthala_series_filter"',
        'prometheus.exporter.self "alloy_self"',
        'prometheus.scrape "alloy_self"',
        'prometheus.relabel "alloy_self_filter"',
        'prometheus.remote_write "grafana_cloud"',
        'loki.relabel "alloy_logs"',
        'loki.write "grafana_cloud"',
    ):
        assert required_block in alloy_text, f"Missing Alloy component: {required_block}"

    # All cloud endpoints/tokens must be read via sys.env(...) (zero hardcoded secrets)
    for env_var in (
        "GRAFANA_PROM_REMOTE_WRITE_URL",
        "GRAFANA_PROM_USERNAME",
        "GRAFANA_LOKI_URL",
        "GRAFANA_LOKI_USERNAME",
        "GRAFANA_CLOUD_API_TOKEN",
    ):
        assert f'sys.env("{env_var}")' in alloy_text

    # Extract both allowlist regexes from config.alloy
    allow_patterns = [
        re.compile(match.group(1)) for match in re.finditer(r'regex\s*=\s*"([^"]+)"', alloy_text)
    ]
    assert len(allow_patterns) >= 2

    # Parse 1-page SRE dashboard JSON
    dashboard: dict[str, Any] = json.loads(SRE_DASHBOARD.read_text(encoding="utf-8"))
    assert dashboard["uid"] == "arthala-id-sre-v1"
    assert dashboard["schemaVersion"] >= 39
    assert "Arthala ID" in dashboard["title"]

    # Must define a portable Prometheus template datasource variable
    template_vars = dashboard["templating"]["list"]
    assert any(v["name"] == "datasource" and v["query"] == "prometheus" for v in template_vars)

    panels: list[dict[str, Any]] = dashboard["panels"]
    assert len(panels) == 12
    panel_ids = [p["id"] for p in panels]
    assert len(panel_ids) == len(set(panel_ids)), "Duplicate Grafana panel IDs"

    # Collect all PromQL expressions and verify all metrics pass Alloy's relabel allowlists
    all_exprs: list[str] = []
    for panel in panels:
        grid = panel["gridPos"]
        assert 0 <= grid["x"] < 24 and grid["x"] + grid["w"] <= 24
        targets = panel.get("targets", [])
        assert targets, f"Panel '{panel['title']}' has no Prometheus targets"
        for target in targets:
            expr = str(target.get("expr", "")).strip()
            assert expr, f"Panel '{panel['title']}' contains empty PromQL expression"
            all_exprs.append(expr)

    joined_exprs = "\n".join(all_exprs)

    # Core Task 5.2 metrics must be represented on the 1-page SRE dashboard
    required_dashboard_metrics = (
        "up",
        "http_requests_total",
        "http_request_duration_highr_seconds_bucket",
        "http_request_duration_seconds_bucket",
        "worker_kafka_connected",
        "worker_kafka_consumer_lag",
        "worker_kafka_consumer_lag_total",
        "worker_kafka_messages_consumed_total",
        "worker_alerts_dispatched_total",
        "worker_alerts_deferred_free_total",
        "worker_kafka_reconnects_total",
        "arthala_container_memory_usage_bytes",
        "arthala_container_memory_limit_bytes",
        "process_resident_memory_bytes",
        "arthala_api_prediction_latency_seconds_bucket",
        "arthala_api_predictions_total",
        "arthala_api_quarantine_rows_latest",
        "arthala_api_drift_detected",
    )
    for metric_name in required_dashboard_metrics:
        assert metric_name in joined_exprs, f"Dashboard missing metric: {metric_name}"
        assert any(pat.search(metric_name) for pat in allow_patterns), (
            f"Alloy relabel allowlist would drop dashboard metric '{metric_name}'!"
        )
