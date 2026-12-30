"""Regression tests for lazy pipeline package exports and ``python -m`` CLI entrypoints.

Guards against ``runpy`` double-import bugs where a package ``__init__.py`` eagerly
imports a CLI submodule containing module-level Prometheus collectors, triggering
``prometheus_client.registry.DuplicateTimeseries`` (e.g., ``python -m
pipelines.ingestion.sync_neon`` in ``etl_daily.yml``).
"""

from __future__ import annotations

import importlib
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]

LAZY_PIPELINE_PACKAGES: tuple[str, ...] = (
    "pipelines.ingestion",
    "pipelines.ml",
    "pipelines.replay",
)

PIPELINE_CLI_MODULES: tuple[str, ...] = (
    "pipelines.ingestion.cloud_bootstrap",
    "pipelines.ingestion.runner",
    "pipelines.ingestion.sync_neon",
    "pipelines.ingestion.vps_audit",
    "pipelines.ml.labels",
    "pipelines.ml.train",
    "pipelines.ml.promote",
    "pipelines.ml.score",
    "pipelines.ml.monitor",
    "pipelines.ml.dividend_safety",
    "pipelines.replay.producer",
)


@pytest.mark.parametrize("package_name", LAZY_PIPELINE_PACKAGES)
def test_importing_pipeline_package_does_not_eagerly_load_submodules(package_name: str) -> None:
    """Importing a pipeline package must not pre-populate any child submodule in ``sys.modules``."""
    probe = (
        f"import importlib, sys; "
        f"importlib.import_module({package_name!r}); "
        f"loaded = sorted(m for m in sys.modules if m.startswith({f'{package_name}.'!r})); "
        f"assert not loaded, f'Eagerly imported submodules: {{loaded}}'"
    )
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", probe],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert result.returncode == 0, (
        f"Fresh import of {package_name} failed:\n"
        f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
    )


@pytest.mark.parametrize("package_name", LAZY_PIPELINE_PACKAGES)
def test_pipeline_package_lazy_exports_resolve_cleanly(package_name: str) -> None:
    """Every ``__all__`` symbol must map in ``_LAZY_EXPORTS``, resolve, and appear in ``dir()``."""
    pkg = importlib.import_module(package_name)
    exported = set(pkg.__all__)
    lazy_map: dict[str, str] = pkg._LAZY_EXPORTS

    assert exported == set(lazy_map), f"{package_name}.__all__ and _LAZY_EXPORTS diverged"
    assert exported.issubset(set(dir(pkg)))

    for symbol in pkg.__all__:
        assert getattr(pkg, symbol) is not None

    missing_symbol = "__nonexistent_arthala_symbol__"
    with pytest.raises(AttributeError, match="has no attribute"):
        getattr(pkg, missing_symbol)


@pytest.mark.parametrize("module_name", PIPELINE_CLI_MODULES)
def test_pipeline_cli_runs_via_python_m_without_duplicate_metrics(module_name: str) -> None:
    """Running ``python -m <cli> --help`` must exit 0 with no ``runpy`` or Prometheus collisions."""
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-m", module_name, "--help"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert result.returncode == 0, (
        f"`python -m {module_name} --help` exited with {result.returncode}:\n"
        f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
    )
    assert "usage:" in result.stdout.lower()
    assert "DuplicateTimeseries" not in result.stderr
    assert "found in sys.modules after import of package" not in result.stderr
