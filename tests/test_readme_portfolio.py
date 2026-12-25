"""Portfolio README link, asset-size, and showcase completeness guardrails (Task 5.4)."""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
README_PATH = REPO_ROOT / "README.md"
ASSETS_DIR = REPO_ROOT / "docs" / "assets"

MAX_ASSET_BYTES = 1024 * 1024  # Matches `.pre-commit-config.yaml` check-added-large-files


def test_readme_contains_required_portfolio_sections_and_live_links() -> None:
    """Ensure README.md showcases branding, live links, Mermaid, matrix, screenshots & demo."""
    text = README_PATH.read_text(encoding="utf-8")

    for required_fragment in (
        "Arthala ID",
        "Robit Al Hazmi",
        "```mermaid",
        "https://arthala-id.robitalhazmi.workers.dev",
        "https://arthala-api.34.128.118.155.sslip.io",
        "@ArthalaIDBot",
        "Enterprise Data Engineering & MLOps Traceability Matrix",
        "3-Minute Live System Architecture Demo Script",
        "docs/assets/arthala-id-demo.gif",
        "docs/assets/screener-desktop.png",
        "docs/assets/ticker-bbca-desktop.png",
        "docs/assets/watchlist-telegram-desktop.png",
        "docs/assets/status-id-desktop.png",
    ):
        assert required_fragment in text, (
            f"README.md missing required section/link: {required_fragment}"
        )


def test_readme_relative_links_and_assets_exist_within_size_budget() -> None:
    """Every relative markdown link/image in README.md must resolve and stay under 1 MiB."""
    text = README_PATH.read_text(encoding="utf-8")
    link_pattern = re.compile(r"!?\[[^\]]*\]\(([^)]+)\)")

    checked = 0
    for match in link_pattern.finditer(text):
        target = match.group(1).strip().split("#", 1)[0]
        if not target or target.startswith(("http://", "https://", "mailto:")):
            continue
        resolved = (REPO_ROOT / target).resolve()
        assert resolved.exists(), f"Broken relative link in README.md: {target}"
        checked += 1

    assert checked >= 20, f"Expected >=20 verified relative links in README.md, found {checked}"

    asset_files = sorted(p for p in ASSETS_DIR.iterdir() if p.is_file())
    assert len(asset_files) >= 5
    for asset in asset_files:
        size = asset.stat().st_size
        assert 0 < size <= MAX_ASSET_BYTES, (
            f"Asset {asset.name} is {size} bytes (exceeds {MAX_ASSET_BYTES} pre-commit limit)"
        )
