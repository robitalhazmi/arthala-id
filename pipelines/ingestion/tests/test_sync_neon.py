"""Offline unit & integration tests for ``pipelines/ingestion/sync_neon.py`` (Task 1.4)."""

from __future__ import annotations

import io
import json
import math
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Any, Literal

import pandas as pd
import pytest
from dbt.cli.main import dbtRunner

from pipelines.ingestion.contracts import R2StorageSettings
from pipelines.ingestion.sync_neon import (
    BASELINE_MODEL_VERSION,
    PIPELINE_NAME_NEON_SYNC,
    SQL_UPSERT_MART_SCREENER_LATEST,
    DuckDBCatalogSourceReader,
    LakehouseServingBundle,
    NeonSyncRunner,
    NeonSyncSettings,
    PostgresNeonBatchWriter,
    S3ParquetSourceReader,
    assert_local_postgres_url,
    build_dim_tickers_params,
    build_dividend_calendar_params,
    build_quarterly_financials_params,
    build_screener_latest_params,
    build_source_reader,
    main,
)


class InMemoryRunStore:
    """In-memory ``pipeline_runs`` store for deterministic sync telemetry assertions."""

    def __init__(self) -> None:
        self.runs: list[dict[str, Any]] = []

    def get_latest_watermark(self, pipeline_name: str) -> str | None:
        for run in reversed(self.runs):
            if run["pipeline_name"] == pipeline_name and run["status"] == "SUCCESS":
                wm = run.get("watermark_value")
                return str(wm) if wm is not None else None
        return None

    def start_run(self, pipeline_name: str) -> str:
        run_id = f"run-{len(self.runs) + 1}"
        self.runs.append(
            {
                "run_id": run_id,
                "pipeline_name": pipeline_name,
                "status": "RUNNING",
                "rows_processed": 0,
                "rows_quarantined": 0,
                "watermark_value": None,
            }
        )
        return run_id

    def finish_run(
        self,
        run_id: str,
        *,
        status: Literal["SUCCESS", "PARTIAL", "FAILED"],
        rows_processed: int,
        rows_quarantined: int,
        watermark_value: str | None,
    ) -> None:
        for run in self.runs:
            if run["run_id"] == run_id:
                run["status"] = status
                run["rows_processed"] = rows_processed
                run["rows_quarantined"] = rows_quarantined
                run["watermark_value"] = watermark_value
                return


class StatefulFakeNeonWriter:
    """Simulates Neon Postgres primary keys, FK order, and ML score preservation."""

    def __init__(self, *, fail_on_screener: bool = False) -> None:
        self.call_order: list[str] = []
        self.dim_tickers: dict[str, tuple[Any, ...]] = {}
        self.quarterly_financials: dict[tuple[str, int, int], tuple[Any, ...]] = {}
        self.dividend_calendar: dict[tuple[str, date, float], tuple[Any, ...]] = {}
        self.screener_latest: dict[str, dict[str, Any]] = {}
        self._fail_on_screener = fail_on_screener

    def _assert_fk_ticker(self, ticker: str) -> None:
        if ticker not in self.dim_tickers:
            raise RuntimeError(f"Foreign key violation: {ticker} missing from dim_tickers")

    def upsert_dim_tickers(self, rows: Sequence[tuple[Any, ...]]) -> int:
        self.call_order.append("dim_tickers")
        for r in rows:
            self.dim_tickers[str(r[0])] = r
        return len(rows)

    def upsert_quarterly_financials(self, rows: Sequence[tuple[Any, ...]]) -> int:
        self.call_order.append("fct_quarterly_financials")
        for r in rows:
            tkr = str(r[0])
            self._assert_fk_ticker(tkr)
            self.quarterly_financials[(tkr, int(r[1]), int(r[2]))] = r
        return len(rows)

    def upsert_dividend_calendar(self, rows: Sequence[tuple[Any, ...]]) -> int:
        self.call_order.append("fct_dividend_calendar")
        for r in rows:
            tkr = str(r[0])
            self._assert_fk_ticker(tkr)
            self.dividend_calendar[(tkr, r[4], float(r[2]))] = r
        return len(rows)

    def upsert_screener_latest(self, rows: Sequence[tuple[Any, ...]]) -> int:
        self.call_order.append("mart_screener_latest")
        if self._fail_on_screener:
            raise RuntimeError("Simulated Neon transient network error")

        for r in rows:
            tkr = str(r[0])
            self._assert_fk_ticker(tkr)
            incoming_ver = str(r[20])
            existing = self.screener_latest.get(tkr)
            preserve_ml = (
                existing is not None
                and incoming_ver == BASELINE_MODEL_VERSION
                and str(existing["model_version"]) != BASELINE_MODEL_VERSION
            )
            self.screener_latest[tkr] = {
                "ticker": tkr,
                "as_of_date": r[1],
                "close_price": r[2],
                "distress_prob": existing["distress_prob"] if preserve_ml and existing else r[16],
                "risk_tier": existing["risk_tier"] if preserve_ml and existing else r[17],
                "shap_top3_en": existing["shap_top3_en"] if preserve_ml and existing else r[18],
                "shap_top3_id": existing["shap_top3_id"] if preserve_ml and existing else r[19],
                "model_version": existing["model_version"]
                if preserve_ml and existing
                else incoming_ver,
            }
        return len(rows)


class FakeS3ParquetStore:
    """In-memory S3 mock implementing ``list_objects_v2`` and ``get_object``."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_df(self, bucket: str, key: str, df: pd.DataFrame) -> None:
        buf = io.BytesIO()
        df.to_parquet(buf, index=False, engine="pyarrow")
        self.objects[(bucket, key)] = buf.getvalue()

    def list_objects_v2(self, *, Bucket: str, Prefix: str) -> dict[str, Any]:  # noqa: N803
        matched = [
            {"Key": key}
            for (bkt, key) in sorted(self.objects)
            if bkt == Bucket and key.startswith(Prefix)
        ]
        return {"Contents": matched}

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:  # noqa: N803
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}


def test_settings_and_localhost_guardrail() -> None:
    """Verify direct URL preference and localhost guardrail enforcement."""
    settings = NeonSyncSettings(
        DATABASE_URL="postgresql://u:password@ep-pooler.aws.neon.tech/neondb",
        DATABASE_URL_UNPOOLED="postgresql://u:password@ep.aws.neon.tech/neondb",
    )
    assert settings.resolved_postgres_url() == "postgresql://u:password@ep.aws.neon.tech/neondb"

    fallback = NeonSyncSettings(
        DATABASE_URL="postgresql://arthala:password@localhost:5432/arthala",
        DATABASE_URL_UNPOOLED="",
    )
    assert (
        fallback.resolved_postgres_url() == "postgresql://arthala:password@localhost:5432/arthala"
    )
    assert_local_postgres_url(fallback.resolved_postgres_url())

    with pytest.raises(RuntimeError, match="Refusing to run '--env local'"):
        assert_local_postgres_url("postgresql://u:password@ep-bold-boat.aws.neon.tech/neondb")


def test_parameter_builders_clean_edge_cases_and_preserve_sql_contract() -> None:
    """Verify NaN/inf scrubbing, STOCK_SPLIT filtering, notation parsing, and ML SQL clause."""
    assert (
        f"WHEN EXCLUDED.model_version = '{BASELINE_MODEL_VERSION}'"
        in SQL_UPSERT_MART_SCREENER_LATEST
    )

    tickers_df = pd.DataFrame(
        [
            {
                "ticker": "wskt.jk",
                "company_name": "PT Waskita Karya (Persero) Tbk",
                "sector": "Infrastructures",
                "sub_sector": "Heavy Constructions",
                "listing_board": "Watchlist",
                "special_notations": '["E", "L", "X"]',
                "is_active": True,
            },
            {
                "ticker": "BBCA",
                "company_name": "PT Bank Central Asia Tbk",
                "sector": "Financials",
                "sub_sector": "Banks",
                "listing_board": "Main",
                "special_notations": [],
                "is_active": True,
            },
        ]
    )
    ticker_params = build_dim_tickers_params(tickers_df, extra_tickers=["ASII"])
    assert [r[0] for r in ticker_params] == ["ASII", "BBCA", "WSKT"]
    wskt_tuple = next(r for r in ticker_params if r[0] == "WSKT")
    assert wskt_tuple[5] == ["E", "L", "X"]

    fin_df = pd.DataFrame(
        [
            {
                "ticker": "BBCA",
                "fiscal_year": 2026,
                "fiscal_quarter": 3,
                "revenue_idr": 78_000.0,
                "net_income_idr": 41_200.0,
                "operating_cf_idr": 46_500.0,
                "total_assets_idr": 1_450_000.0,
                "total_liabilities_idr": 1_190_000.0,
                "total_equity_idr": 260_000.0,
                "short_term_debt_idr": float("nan"),
                "cash_and_equivalents_idr": 95_000.0,
                "eps": float("inf"),
                "filing_date": "2026-10-28",
            },
            {
                "ticker": "BBCA",
                "fiscal_year": 2026,
                "fiscal_quarter": 9,  # Invalid quarter -> skipped
                "filing_date": "2026-10-28",
            },
        ]
    )
    fin_params = build_quarterly_financials_params(fin_df)
    assert len(fin_params) == 1
    assert fin_params[0][9] is None  # NaN scrubbed to None
    assert fin_params[0][10] == 95_000.0  # cash_and_equivalents_idr preserved
    assert fin_params[0][11] is None  # +inf eps scrubbed to None
    assert fin_params[0][12] == date(2026, 10, 28)

    corp_df = pd.DataFrame(
        [
            {
                "ticker": "BBCA",
                "action_type": "STOCK_SPLIT",
                "dividend_per_share": None,
                "split_ratio": 5.0,
                "cum_date": "2026-05-10",
            },
            {
                "ticker": "BBCA",
                "action_type": "CASH_DIVIDEND",
                "fiscal_year": 2026,
                "dividend_per_share": 270.0,
                "currency": "IDR",
                "cum_date": "2026-11-10",
                "ex_date": "2026-11-11",
                "recording_date": "2026-11-12",
                "payment_date": "2026-11-28",
                "payout_ratio_pct": 55.0,
            },
        ]
    )
    div_params = build_dividend_calendar_params(corp_df)
    assert len(div_params) == 1
    assert div_params[0][0] == "BBCA"
    assert math.isclose(float(div_params[0][2]), 270.0)

    scr_df = pd.DataFrame(
        [
            {
                "ticker": "BBCA",
                "as_of_date": "2026-11-28",
                "close_price": 9890.0,
                "daily_change_pct": 0.41,
                "volume": 52_400_000,
                "shap_top3_en": [{"feature": "roe_pct", "impact": -0.12}],
                "shap_top3_id": "not-json",
                "model_version": "",
            }
        ]
    )
    scr_params = build_screener_latest_params(scr_df)
    assert len(scr_params) == 1
    assert json.loads(scr_params[0][18]) == [{"feature": "roe_pct", "impact": -0.12}]
    assert scr_params[0][19] == "[]"
    assert scr_params[0][20] == BASELINE_MODEL_VERSION


def test_end_to_end_duckdb_to_neon_idempotency_and_ml_preservation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Materialize dbt Silver/Gold into DuckDB, then verify double-run idempotent Neon sync."""
    duckdb_path = tmp_path / "arthala_sync_test.duckdb"
    monkeypatch.setenv("DBT_DUCKDB_PATH", str(duckdb_path))
    monkeypatch.setenv("DBT_SOURCE_MODE", "seeds")

    project_dir = str(Path("pipelines/dbt").resolve())
    res = dbtRunner().invoke(
        ["run", "--project-dir", project_dir, "--profiles-dir", project_dir, "--target", "ci"]
    )
    assert res.success, f"dbt run failed: {res.exception}"

    reader = DuckDBCatalogSourceReader(duckdb_path)
    writer = StatefulFakeNeonWriter()
    run_store = InMemoryRunStore()
    sync_runner = NeonSyncRunner(
        source_reader=reader,
        batch_writer=writer,
        run_store=run_store,
    )

    first = sync_runner.sync_all()
    assert first.status == "SUCCESS"
    assert first.tickers_upserted == 8
    assert first.financials_upserted == 88
    assert first.dividends_upserted == 28
    assert first.screener_upserted == 8
    assert first.total_rows_upserted == 132
    assert first.watermark_value == "2026-11-28"
    assert writer.call_order == [
        "dim_tickers",
        "fct_quarterly_financials",
        "fct_dividend_calendar",
        "mart_screener_latest",
    ]

    # Simulate Phase 2 LightGBM batch scorer populating production score & SHAP on BBCA
    writer.screener_latest["BBCA"]["model_version"] = "lgbm-distress-v1.0.0"
    writer.screener_latest["BBCA"]["distress_prob"] = 0.01234
    writer.screener_latest["BBCA"]["shap_top3_en"] = '[{"feature": "altman_z_score"}]'

    # Re-run sync: counts must stay identical (zero duplicates) and BBCA ML fields stay intact
    second = sync_runner.sync_all()
    assert second.status == "SUCCESS"
    assert len(writer.dim_tickers) == 8
    assert len(writer.quarterly_financials) == 88
    assert len(writer.dividend_calendar) == 28
    assert len(writer.screener_latest) == 8
    assert writer.screener_latest["BBCA"]["model_version"] == "lgbm-distress-v1.0.0"
    assert writer.screener_latest["BBCA"]["distress_prob"] == 0.01234
    assert writer.screener_latest["WSKT"]["model_version"] == BASELINE_MODEL_VERSION
    assert run_store.get_latest_watermark(PIPELINE_NAME_NEON_SYNC) == "2026-11-28"

    # Verify FAILED telemetry recording when writer raises
    failing_runner = NeonSyncRunner(
        source_reader=reader,
        batch_writer=StatefulFakeNeonWriter(fail_on_screener=True),
        run_store=run_store,
    )
    with pytest.raises(RuntimeError, match="Simulated Neon transient network error"):
        failing_runner.sync_all()
    assert run_store.runs[-1]["status"] == "FAILED"


def test_s3_parquet_source_reader_selects_latest_snapshot() -> None:
    """Verify S3ParquetSourceReader loads Silver partitions and picks latest Gold dt= snapshot."""
    s3 = FakeS3ParquetStore()
    bkt = "arthala-lakehouse"

    s3.put_df(
        bkt,
        "silver/dim_tickers/latest.parquet",
        pd.DataFrame([{"ticker": "BBCA", "company_name": "PT Bank Central Asia Tbk"}]),
    )
    s3.put_df(
        bkt,
        "silver/fct_quarterly_financials/fiscal_year=2025/data.parquet",
        pd.DataFrame([{"ticker": "BBCA", "fiscal_year": 2025, "fiscal_quarter": 4}]),
    )
    s3.put_df(
        bkt,
        "silver/fct_quarterly_financials/fiscal_year=2026/data.parquet",
        pd.DataFrame([{"ticker": "BBCA", "fiscal_year": 2026, "fiscal_quarter": 3}]),
    )
    s3.put_df(
        bkt,
        "silver/fct_corporate_actions/year=2026/data.parquet",
        pd.DataFrame(
            [
                {
                    "ticker": "BBCA",
                    "action_type": "CASH_DIVIDEND",
                    "dividend_per_share": 270.0,
                    "cum_date": "2026-11-10",
                }
            ]
        ),
    )
    s3.put_df(
        bkt,
        "gold/mart_screener_snapshot/dt=2026-11-27/data.parquet",
        pd.DataFrame([{"ticker": "BBCA", "as_of_date": "2026-11-27", "close_price": 9800.0}]),
    )
    s3.put_df(
        bkt,
        "gold/mart_screener_snapshot/dt=2026-11-28/data.parquet",
        pd.DataFrame([{"ticker": "BBCA", "as_of_date": "2026-11-28", "close_price": 9890.0}]),
    )

    reader = S3ParquetSourceReader(settings=R2StorageSettings(R2_BUCKET=bkt), s3_client=s3)
    bundle = reader.load_serving_bundle()
    assert len(bundle.dim_tickers) == 1
    assert len(bundle.fct_quarterly_financials) == 2
    assert len(bundle.fct_corporate_actions) == 1
    assert len(bundle.mart_screener_snapshot) == 1
    assert float(bundle.mart_screener_snapshot.iloc[0]["close_price"]) == 9890.0


def test_postgres_neon_batch_writer_pgbouncer_safe_and_cli_main(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify psycopg prepare_threshold=None chunking and CLI entrypoint wiring."""
    executed_batches: list[tuple[str, int]] = []
    connect_kwargs: list[dict[str, Any]] = []
    commits: list[bool] = []

    class FakeCursor:
        def __enter__(self) -> FakeCursor:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def execute(self, sql: str) -> None:
            executed_batches.append((sql.strip().splitlines()[0], 1))

        def executemany(self, sql: str, params_seq: Sequence[tuple[Any, ...]]) -> None:
            executed_batches.append((sql.strip().splitlines()[0], len(params_seq)))

    class FakeConn:
        def __enter__(self) -> FakeConn:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def cursor(self) -> FakeCursor:
            return FakeCursor()

        def commit(self) -> None:
            commits.append(True)

    def fake_connect(url: str, **kwargs: Any) -> FakeConn:
        connect_kwargs.append({"url": url, **kwargs})
        return FakeConn()

    monkeypatch.setattr("pipelines.ingestion.sync_neon.psycopg.connect", fake_connect)

    pg_writer = PostgresNeonBatchWriter(
        "postgresql://arthala:password@localhost:5432/arthala",
        chunk_size=2,
    )
    sample_rows: list[tuple[Any, ...]] = [
        ("BBCA", "BCA", "Financials", "Banks", "Main", [], True),
        ("BBRI", "BRI", "Financials", "Banks", "Main", [], True),
        ("BMRI", "Mandiri", "Financials", "Banks", "Main", [], True),
    ]
    count = pg_writer.upsert_dim_tickers(sample_rows)
    assert count == 3
    assert pg_writer.upsert_dim_tickers([]) == 0
    assert connect_kwargs[0]["prepare_threshold"] is None
    assert [n for _, n in executed_batches] == [2, 1]
    assert len(commits) == 1

    # Verify upsert_dividend_calendar prunes shifted cum_date duplicates before upserting
    executed_batches.clear()
    div_sample: list[tuple[Any, ...]] = [
        (
            "BBCA",
            2025,
            281.0,
            "IDR",
            date(2026, 3, 27),
            date(2026, 3, 30),
            date(2026, 3, 31),
            date(2026, 4, 17),
            60.19,
            None,
        ),
    ]
    assert pg_writer.upsert_dividend_calendar(div_sample) == 1
    assert pg_writer.upsert_dividend_calendar([]) == 0
    assert len(executed_batches) == 3
    assert "ALTER TABLE fct_dividend_calendar" in executed_batches[0][0]
    assert "DELETE FROM fct_dividend_calendar" in executed_batches[1][0]
    assert "INSERT INTO fct_dividend_calendar" in executed_batches[2][0]

    # Verify upsert_quarterly_financials ensures additive cash_and_equivalents_idr column
    executed_batches.clear()
    fin_sample: list[tuple[Any, ...]] = [
        (
            "ASII",
            2026,
            3,
            245_000.0,
            25_000.0,
            26_000.0,
            470_000.0,
            220_000.0,
            250_000.0,
            64_000.0,
            47_500.0,
            544.0,
            date(2026, 10, 30),
        ),
    ]
    assert pg_writer.upsert_quarterly_financials(fin_sample) == 1
    assert pg_writer.upsert_quarterly_financials([]) == 0
    assert len(executed_batches) == 2
    assert "ADD COLUMN IF NOT EXISTS cash_and_equivalents_idr" in executed_batches[0][0]
    assert "INSERT INTO fct_quarterly_financials" in executed_batches[1][0]

    # Verify build_source_reader fallback when DuckDB file does not exist
    empty_settings = NeonSyncSettings(DBT_DUCKDB_PATH=str(tmp_path / "missing.duckdb"))
    auto_reader = build_source_reader(empty_settings, env_mode="prod", source_mode="auto")
    assert isinstance(auto_reader, S3ParquetSourceReader)

    # Verify CLI main() end-to-end with stubbed source reader & run store
    class StubReader:
        def load_serving_bundle(self) -> LakehouseServingBundle:
            return LakehouseServingBundle(
                dim_tickers=pd.DataFrame(
                    [{"ticker": "BBCA", "company_name": "PT Bank Central Asia Tbk"}]
                ),
                fct_quarterly_financials=pd.DataFrame(),
                fct_corporate_actions=pd.DataFrame(),
                mart_screener_snapshot=pd.DataFrame(
                    [{"ticker": "BBCA", "as_of_date": "2026-11-28", "close_price": 9890.0}]
                ),
            )

    monkeypatch.setattr(
        "pipelines.ingestion.sync_neon.build_source_reader",
        lambda *a, **kw: StubReader(),
    )
    monkeypatch.setattr(
        "pipelines.ingestion.sync_neon.PostgresPipelineRunStore",
        lambda _url: InMemoryRunStore(),
    )
    monkeypatch.setenv("DATABASE_URL", "postgresql://arthala:password@localhost:5432/arthala")
    monkeypatch.setenv("DATABASE_URL_UNPOOLED", "")

    exit_code = main(["--env", "local", "--source", "auto"])
    assert exit_code == 0
