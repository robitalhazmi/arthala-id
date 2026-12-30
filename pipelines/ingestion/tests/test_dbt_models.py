"""Offline unit & integration tests for ``pipelines/dbt`` Silver & Gold models (Task 1.3)."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pandas as pd
import pytest
from dbt.cli.main import dbtRunner

from pipelines.ingestion.contracts import (
    CorporateActionSchema,
    DisclosureSchema,
    FinancialReportSchema,
    PriceSchema,
    SpecialMonitoringSchema,
    validate_and_quarantine,
)
from pipelines.ingestion.fixtures import export_dbt_seed_fixtures


def _prepare_local_lakehouse_dirs(root: Path) -> None:
    """Pre-create local Hive partition directories for DuckDB COPY Parquet export."""
    (root / "silver" / "dim_tickers").mkdir(parents=True, exist_ok=True)
    for yr in (2023, 2024, 2025, 2026):
        (root / "silver" / "fct_quarterly_financials" / f"fiscal_year={yr}").mkdir(
            parents=True, exist_ok=True
        )
        (root / "silver" / "fct_corporate_actions" / f"year={yr}").mkdir(
            parents=True, exist_ok=True
        )
        (root / "gold" / "feat_distress_anomaly" / f"fiscal_year={yr}").mkdir(
            parents=True, exist_ok=True
        )
        (root / "gold" / "feat_dividend_safety" / f"fiscal_year={yr}").mkdir(
            parents=True, exist_ok=True
        )
        for mo in ("03", "04", "07", "10", "11"):
            (root / "silver" / "fct_daily_prices" / f"year={yr}" / f"month={mo}").mkdir(
                parents=True, exist_ok=True
            )
    (root / "gold" / "mart_screener_snapshot" / "dt=2026-11-28").mkdir(parents=True, exist_ok=True)


def test_dbt_seed_fixtures_pass_all_pandera_contracts(tmp_path: Path) -> None:
    """All multi-period dbt seed CSVs must pass Pandera contracts with zero quarantined rows."""
    written = export_dbt_seed_fixtures(tmp_path / "seeds")
    assert set(written) == {
        "bronze_idx_ohlcv",
        "bronze_idx_financials_raw",
        "bronze_idx_dividends_raw",
        "bronze_idx_disclosures_raw",
        "bronze_idx_special_monitoring",
    }

    checks = (
        ("bronze_idx_ohlcv", PriceSchema, 120),
        ("bronze_idx_financials_raw", FinancialReportSchema, 88),
        ("bronze_idx_dividends_raw", CorporateActionSchema, 21),
        ("bronze_idx_disclosures_raw", DisclosureSchema, 8),
        ("bronze_idx_special_monitoring", SpecialMonitoringSchema, 8),
    )
    for key, schema, min_rows in checks:
        df = pd.read_csv(written[key])
        res = validate_and_quarantine(
            df,
            schema,
            source_name=key,
            auto_write_quarantine=False,
        )
        assert res.rows_quarantined == 0, f"{key} had quarantined rows: {res.quarantine_df}"
        assert res.rows_valid >= min_rows


def test_dbt_silver_and_gold_pipeline_and_forensic_formulas(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify dbt parse/run/test, forensic formulas, banking awareness, and Parquet exports."""
    duckdb_path = tmp_path / "arthala_test.duckdb"
    lakehouse_root = tmp_path / "lakehouse"
    _prepare_local_lakehouse_dirs(lakehouse_root)

    monkeypatch.setenv("DBT_DUCKDB_PATH", str(duckdb_path))
    monkeypatch.setenv("DBT_SOURCE_MODE", "seeds")

    project_dir = str(Path("pipelines/dbt").resolve())
    runner = dbtRunner()

    parse_res = runner.invoke(
        [
            "parse",
            "--project-dir",
            project_dir,
            "--profiles-dir",
            project_dir,
            "--target",
            "ci",
        ]
    )
    assert parse_res.success, f"dbt parse failed: {parse_res.exception}"

    vars_json = json.dumps({"local_export_root": str(lakehouse_root)})
    run_res = runner.invoke(
        [
            "run",
            "--project-dir",
            project_dir,
            "--profiles-dir",
            project_dir,
            "--target",
            "ci",
            "--vars",
            vars_json,
        ]
    )
    assert run_res.success, f"dbt run failed: {run_res.exception}"

    test_res = runner.invoke(
        [
            "test",
            "--project-dir",
            project_dir,
            "--profiles-dir",
            project_dir,
            "--target",
            "ci",
        ]
    )
    assert test_res.success, f"dbt test failed: {test_res.exception}"

    with duckdb.connect(str(duckdb_path), read_only=False) as con:
        tickers_df = con.execute(
            "SELECT ticker, listing_board, special_notations, is_fca_monitoring, is_banking_sector "
            "FROM dim_tickers ORDER BY ticker"
        ).df()
        assert len(tickers_df) == 8

        by_ticker = {str(r["ticker"]): r for r in tickers_df.to_dict(orient="records")}
        for bank in ("BBCA", "BBRI", "BMRI", "BBNI"):
            assert bool(by_ticker[bank]["is_banking_sector"]) is True
            assert bool(by_ticker[bank]["is_fca_monitoring"]) is False

        assert by_ticker["WSKT"]["listing_board"] == "Watchlist"
        assert bool(by_ticker["WSKT"]["is_fca_monitoring"]) is True
        assert list(by_ticker["WSKT"]["special_notations"]) == ["E", "L", "X"]

        feat_df = con.execute(
            "SELECT * FROM feat_distress_anomaly WHERE fiscal_year = 2026 AND fiscal_quarter = 3"
        ).df()
        assert len(feat_df) == 8
        feat_by_tkr = {str(r["ticker"]): r for r in feat_df.to_dict(orient="records")}

        # Indonesian banking issuer: healthy Altman Z'' despite structural deposit leverage
        assert float(feat_by_tkr["BBCA"]["altman_z_score"]) > 2.60
        assert float(feat_by_tkr["BBCA"]["roe_pct"]) > 15.0
        assert int(feat_by_tkr["BBCA"]["dividend_streak_3y"]) == 3
        assert float(feat_by_tkr["BBCA"]["rev_growth_yoy_pct"]) > 0.0

        # Non-bank corporate blue chip: strong cash flow quality & low Beneish M-Score
        assert float(feat_by_tkr["ASII"]["altman_z_score"]) > 2.60
        assert float(feat_by_tkr["ASII"]["accruals_ratio"]) < 0.0
        assert float(feat_by_tkr["ASII"]["beneish_m_score"]) < -1.78
        assert int(feat_by_tkr["ASII"]["dividend_streak_3y"]) == 3

        assert float(feat_by_tkr["ASII"]["short_term_debt_pressure"]) < 1.0

        # Distressed FCA issuer (WSKT): negative equity ROE stays negative, Altman Z'' < 1.81
        assert float(feat_by_tkr["WSKT"]["altman_z_score"]) < 1.81
        assert float(feat_by_tkr["WSKT"]["roe_pct"]) < 0.0
        assert float(feat_by_tkr["WSKT"]["short_term_debt_pressure"]) > 10.0
        assert int(feat_by_tkr["WSKT"]["dividend_streak_3y"]) == 0
        assert float(feat_by_tkr["WSKT"]["rev_growth_yoy_pct"]) < 0.0

        # Regression: missing prior-year YoY rows (2024-Q1) must default Beneish ratios to
        # neutral 1.0 (score ~ -2.48) instead of DuckDB LEAST(5.0, NULL) = 5.0 (score ~ 6.5).
        first_q_df = con.execute(
            "SELECT ticker, beneish_m_score, dividend_yield_pct FROM feat_distress_anomaly "
            "WHERE fiscal_year = 2024 AND fiscal_quarter = 1"
        ).df()
        first_q_by_tkr = {str(r["ticker"]): r for r in first_q_df.to_dict(orient="records")}
        for healthy in ("BBCA", "ASII", "TLKM", "UNVR"):
            assert float(first_q_by_tkr[healthy]["beneish_m_score"]) < -1.78, (
                f"{healthy} 2024-Q1 Beneish M-Score corrupted by NULL clamp: "
                f"{first_q_by_tkr[healthy]['beneish_m_score']}"
            )
            assert float(first_q_by_tkr[healthy]["dividend_yield_pct"]) < 100.0

        # Zero lookahead leakage across all 88 issuer-quarter feature rows
        leakage_rows = con.execute(
            "SELECT count(*) FROM feat_distress_anomaly "
            "WHERE price_trade_date > filing_date OR prior_year_filing_date > filing_date"
        ).fetchone()
        assert leakage_rows is not None and int(leakage_rows[0]) == 0

        # Gold screener mart snapshot
        screener_rows = con.execute("SELECT * FROM mart_screener_snapshot").df()
        screener_by_tkr = {str(r["ticker"]): r for r in screener_rows.to_dict(orient="records")}
        assert len(screener_by_tkr) == 8
        assert screener_by_tkr["WSKT"]["risk_tier"] == "HIGH_RISK"
        assert float(screener_by_tkr["WSKT"]["distress_prob"]) >= 0.65
        assert screener_by_tkr["BBCA"]["risk_tier"] == "SAFE"
        assert screener_by_tkr["ASII"]["risk_tier"] == "SAFE"

    # Verify all 6 Medallion Lakehouse Parquet paths per docs/Implementation_Plan.md §5.2
    expected_parquet_paths = (
        lakehouse_root / "silver" / "dim_tickers" / "latest.parquet",
        lakehouse_root / "silver" / "fct_daily_prices" / "year=2026" / "month=11" / "data.parquet",
        lakehouse_root
        / "silver"
        / "fct_quarterly_financials"
        / "fiscal_year=2026"
        / "data.parquet",
        lakehouse_root / "silver" / "fct_corporate_actions" / "year=2026" / "data.parquet",
        lakehouse_root / "gold" / "feat_distress_anomaly" / "fiscal_year=2026" / "data.parquet",
        lakehouse_root / "gold" / "mart_screener_snapshot" / "dt=2026-11-28" / "data.parquet",
    )
    for pq_path in expected_parquet_paths:
        assert pq_path.exists(), f"Missing exported Lakehouse Parquet file: {pq_path}"
        loaded = pd.read_parquet(pq_path)
        assert not loaded.empty

    # Regression: when free-tier feeds omit 2025-Q3 (exact YoY match missing) while audited
    # 2025-Q4 exists with filing_date <= 2026-Q3 filing_date, YoY revenue & net-income growth
    # fall back cleanly to annualized run-rate vs prior FY without distorting Beneish M-Score.
    with duckdb.connect(str(duckdb_path), read_only=False) as con:
        fy25_row = con.execute(
            "SELECT revenue_idr, net_income_idr, filing_date FROM fct_quarterly_financials "
            "WHERE ticker = 'BBCA' AND fiscal_year = 2025 AND fiscal_quarter = 4"
        ).fetchone()
        q3_26_row = con.execute(
            "SELECT revenue_idr, net_income_idr, filing_date FROM fct_quarterly_financials "
            "WHERE ticker = 'BBCA' AND fiscal_year = 2026 AND fiscal_quarter = 3"
        ).fetchone()
        assert fy25_row is not None and q3_26_row is not None
        con.execute(
            "DELETE FROM fct_quarterly_financials "
            "WHERE ticker = 'BBCA' AND fiscal_year = 2025 AND fiscal_quarter = 3"
        )

    fallback_run = runner.invoke(
        [
            "run",
            "--project-dir",
            project_dir,
            "--profiles-dir",
            project_dir,
            "--target",
            "ci",
            "--select",
            "feat_distress_anomaly",
            "mart_screener_snapshot",
            "--vars",
            vars_json,
        ]
    )
    assert fallback_run.success, f"dbt fallback run failed: {fallback_run.exception}"

    fallback_test = runner.invoke(
        [
            "test",
            "--project-dir",
            project_dir,
            "--profiles-dir",
            project_dir,
            "--target",
            "ci",
            "--select",
            "feat_distress_anomaly",
            "mart_screener_snapshot",
        ]
    )
    assert fallback_test.success, f"dbt fallback test failed: {fallback_test.exception}"

    with duckdb.connect(str(duckdb_path), read_only=False) as con:
        fb_feat = con.execute(
            "SELECT rev_growth_yoy_pct, net_inc_growth_yoy_pct, beneish_m_score, "
            "filing_date, prior_year_filing_date "
            "FROM feat_distress_anomaly "
            "WHERE ticker = 'BBCA' AND fiscal_year = 2026 AND fiscal_quarter = 3"
        ).fetchone()
        fb_scr = con.execute(
            "SELECT rev_growth_yoy_pct, net_inc_growth_yoy_pct "
            "FROM mart_screener_snapshot WHERE ticker = 'BBCA'"
        ).fetchone()
        assert fb_feat is not None and fb_scr is not None

        expected_rev_g = round(
            ((float(q3_26_row[0]) * (4.0 / 3.0) - float(fy25_row[0])) / abs(float(fy25_row[0])))
            * 100.0,
            4,
        )
        expected_ni_g = round(
            ((float(q3_26_row[1]) * (4.0 / 3.0) - float(fy25_row[1])) / abs(float(fy25_row[1])))
            * 100.0,
            4,
        )
        assert float(fb_feat[0]) == pytest.approx(expected_rev_g, rel=1e-4)
        assert float(fb_feat[1]) == pytest.approx(expected_ni_g, rel=1e-4)
        assert float(fb_feat[2]) < -1.78  # Beneish M-Score remains uncorrupted
        assert fb_feat[4] <= fb_feat[3]  # Zero look-ahead leakage
        assert float(fb_scr[0]) == pytest.approx(expected_rev_g, rel=1e-4)
        assert float(fb_scr[1]) == pytest.approx(expected_ni_g, rel=1e-4)

    # Regression: Silver fct_corporate_actions deduplicates legacy weekend-shifted cum_dates,
    # infers IDX fiscal_year (RUPST Mar-Jun final -> FY Y-1; post-final June interim -> FY Y),
    # and derives payout_ratio_pct from fct_quarterly_financials EPS when NULL.
    with duckdb.connect(str(duckdb_path), read_only=False) as con:
        con.execute(
            """
            CREATE OR REPLACE VIEW stg_idx_dividends AS
            SELECT * FROM (VALUES
                -- Legacy Sunday cum_date + corrected Friday cum_date for BBCA Rp281 ex-date
                (
                    'BBCA', 'CASH_DIVIDEND', 2026, 281.0, NULL::DOUBLE, 'IDR',
                    DATE '2026-03-29', DATE '2026-03-30', DATE '2026-03-31',
                    DATE '2026-04-17', NULL::DOUBLE
                ),
                (
                    'BBCA', 'CASH_DIVIDEND', 2025, 281.0, NULL::DOUBLE, 'IDR',
                    DATE '2026-03-27', DATE '2026-03-30', DATE '2026-03-31',
                    DATE '2026-04-17', NULL::DOUBLE
                ),
                -- BBCA June 2026 Q1 interim (after March final -> FY 2026)
                (
                    'BBCA', 'CASH_DIVIDEND', 2026, 20.0, NULL::DOUBLE, 'IDR',
                    DATE '2026-06-16', DATE '2026-06-17', DATE '2026-06-18',
                    DATE '2026-07-06', NULL::DOUBLE
                ),
                -- TLKM June 2026 primary RUPST final (no prior Mar-May dividend -> FY 2025)
                (
                    'TLKM', 'CASH_DIVIDEND', 2026, 223.17, NULL::DOUBLE, 'IDR',
                    DATE '2026-06-17', DATE '2026-06-18', DATE '2026-06-19',
                    DATE '2026-07-06', NULL::DOUBLE
                ),
                -- BMRI Jan 2026 late-Dec interim (-> FY 2025)
                (
                    'BMRI', 'CASH_DIVIDEND', 2026, 100.0, NULL::DOUBLE, 'IDR',
                    DATE '2026-01-05', DATE '2026-01-06', DATE '2026-01-07',
                    DATE '2026-01-26', NULL::DOUBLE
                )
            ) AS t(
                ticker, action_type, fiscal_year, dividend_per_share, split_ratio,
                currency, cum_date, ex_date, recording_date, payment_date, payout_ratio_pct
            );
            """
        )

    div_run = runner.invoke(
        [
            "run",
            "--project-dir",
            project_dir,
            "--profiles-dir",
            project_dir,
            "--target",
            "ci",
            "--select",
            "fct_corporate_actions",
            "feat_dividend_safety",
            "--vars",
            vars_json,
        ]
    )
    assert div_run.success, f"dbt dividend regression run failed: {div_run.exception}"

    with duckdb.connect(str(duckdb_path), read_only=False) as con:
        div_df = con.execute(
            "SELECT ticker, fiscal_year, dividend_per_share, cum_date, ex_date, payout_ratio_pct "
            "FROM fct_corporate_actions ORDER BY ticker, ex_date"
        ).df()
        div_safety_df = con.execute(
            "SELECT ticker, fiscal_year, is_fy_dividend_complete "
            "FROM feat_dividend_safety ORDER BY ticker, fiscal_year"
        ).df()

    assert len(div_df) == 4  # Legacy Sunday duplicate deduplicated cleanly!
    div_map = {
        (str(r["ticker"]), str(r["ex_date"])[:10]): r for r in div_df.to_dict(orient="records")
    }
    assert int(div_map[("BBCA", "2026-03-30")]["fiscal_year"]) == 2025
    assert str(div_map[("BBCA", "2026-03-30")]["cum_date"])[:10] == "2026-03-27"
    assert float(div_map[("BBCA", "2026-03-30")]["payout_ratio_pct"]) > 0.0
    assert int(div_map[("BBCA", "2026-06-17")]["fiscal_year"]) == 2026
    assert int(div_map[("TLKM", "2026-06-18")]["fiscal_year"]) == 2025
    assert int(div_map[("BMRI", "2026-01-06")]["fiscal_year"]) == 2025

    safety_map = {
        (str(r["ticker"]), int(r["fiscal_year"])): bool(r["is_fy_dividend_complete"])
        for r in div_safety_df.to_dict(orient="records")
    }
    assert safety_map[("BBCA", 2025)] is True
    assert safety_map[("TLKM", 2025)] is True
    assert safety_map[("BMRI", 2025)] is True
    # Interim-only FY 2026 prior to 2027 RUPS final dividend season must stay incomplete
    assert safety_map[("BBCA", 2026)] is False
