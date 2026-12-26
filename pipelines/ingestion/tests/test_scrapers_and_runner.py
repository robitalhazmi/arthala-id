"""Offline unit & integration tests for Task 1.2 scrapers, Bronze writer, and runner."""

from __future__ import annotations

import io
from collections.abc import Mapping, Sequence
from datetime import date, timedelta
from typing import Any, Literal

import pandas as pd
import psycopg
import pytest
from botocore.exceptions import ClientError

from pipelines.ingestion.contracts import (
    FinancialReportSchema,
    QuarantineWriter,
    R2StorageSettings,
)
from pipelines.ingestion.fixtures import build_fixture_financials
from pipelines.ingestion.idx_collector import (
    BotChallengeError,
    CurlCffiTransport,
    IdxCollector,
    classify_disclosure_category,
    compute_filing_hash,
)
from pipelines.ingestion.market_collector import (
    MarketCollector,
    RawYFinanceFinancials,
    YFinanceMarketProvider,
    chunk_tickers,
    infer_idx_dividend_fiscal_year,
    normalize_idx_ticker,
    normalize_yfinance_financials,
    to_yahoo_symbol,
)
from pipelines.ingestion.runner import (
    BronzeParquetWriter,
    IngestionRunner,
    IngestionSettings,
    PostgresPipelineRunStore,
    assert_local_endpoints,
    load_ingestion_settings,
)
from pipelines.ingestion.runner import (
    main as runner_main,
)


class InMemoryS3Bucket:
    """In-memory S3/B2/R2 object store supporting get_object and put_object."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:  # noqa: N803
        data = self.objects.get((Bucket, Key))
        if data is None:
            raise ClientError(
                {"Error": {"Code": "NoSuchKey", "Message": "Not found"}},
                "GetObject",
            )
        return {"Body": io.BytesIO(data)}

    def put_object(
        self,
        *,
        Bucket: str,  # noqa: N803
        Key: str,  # noqa: N803
        Body: bytes,  # noqa: N803
        ContentType: str = "application/octet-stream",  # noqa: N803
    ) -> dict[str, Any]:
        assert ContentType
        self.objects[(Bucket, Key)] = Body
        return {"ETag": '"mem-etag"'}


class InMemoryRunStore:
    """In-memory implementation of ``PipelineRunStoreProtocol`` for offline tests."""

    def __init__(self) -> None:
        self.runs: list[dict[str, Any]] = []
        self._counter = 0

    def get_latest_watermark(self, pipeline_name: str) -> str | None:
        for rec in reversed(self.runs):
            if (
                rec["pipeline_name"] == pipeline_name
                and rec["status"] in {"SUCCESS", "PARTIAL"}
                and rec["watermark_value"] is not None
            ):
                return str(rec["watermark_value"])
        return None

    def start_run(self, pipeline_name: str) -> str:
        self._counter += 1
        run_id = f"run-{self._counter:04d}"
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
        for rec in self.runs:
            if rec["run_id"] == run_id:
                rec["status"] = status
                rec["rows_processed"] = rows_processed
                rec["rows_quarantined"] = rows_quarantined
                rec["watermark_value"] = watermark_value
                return


class FakeMarketProvider:
    """Offline fake ``yfinance`` provider testing batching, retries, dividends, and splits."""

    def __init__(self, *, fail_first_ohlcv: bool = False) -> None:
        self.fail_first_ohlcv = fail_first_ohlcv
        self.ohlcv_calls: list[list[str]] = []
        self._failed_once = False

    def fetch_ohlcv_batch(
        self,
        yahoo_symbols: Sequence[str],
        *,
        start_date: date,
        end_date: date,
    ) -> pd.DataFrame:
        assert start_date <= end_date
        self.ohlcv_calls.append(list(yahoo_symbols))
        if self.fail_first_ohlcv and not self._failed_once:
            self._failed_once = True
            raise TimeoutError("simulated transient Yahoo Finance timeout")

        idx = pd.DatetimeIndex(["2026-11-26", "2026-11-27"])
        if len(yahoo_symbols) == 1:
            return pd.DataFrame(
                {
                    "Open": [9800.0, 9850.0],
                    "High": [9900.0, 9950.0],
                    "Low": [9750.0, 9800.0],
                    "Close": [9850.0, 9925.0],
                    "Adj Close": [9850.0, 9925.0],
                    "Volume": [40_000_000, 45_000_000],
                },
                index=idx,
            )

        frames: dict[tuple[str, str], list[float]] = {}
        for sym in yahoo_symbols:
            frames[(sym, "Open")] = [4600.0, 4620.0]
            frames[(sym, "High")] = [4680.0, 4700.0]
            frames[(sym, "Low")] = [4580.0, 4600.0]
            frames[(sym, "Close")] = [4650.0, 4675.0]
            frames[(sym, "Adj Close")] = [4650.0, 4675.0]
            frames[(sym, "Volume")] = [80_000_000.0, 85_000_000.0]
        return pd.DataFrame(frames, index=idx)

    def fetch_ticker_actions(
        self,
        yahoo_symbol: str,
        *,
        start_date: date,
    ) -> tuple[pd.Series[float], pd.Series[float]]:
        assert start_date
        if yahoo_symbol == "BBCA.JK":
            divs = pd.Series([270.0], index=pd.DatetimeIndex(["2026-11-11"]))
            splits = pd.Series(dtype=float)
            return divs, splits
        if yahoo_symbol == "BMRI.JK":
            divs = pd.Series(dtype=float)
            splits = pd.Series([2.0], index=pd.DatetimeIndex(["2026-11-16"]))
            return divs, splits
        return pd.Series(dtype=float), pd.Series(dtype=float)


def test_market_collector_batching_retry_and_actions() -> None:
    assert normalize_idx_ticker(" bbca.jk ") == "BBCA"
    assert to_yahoo_symbol("bbri") == "BBRI.JK"
    assert chunk_tickers(["BBCA", "bbca.jk", "BBRI", "BMRI"], batch_size=2) == [
        ["BBCA", "BBRI"],
        ["BMRI"],
    ]
    with pytest.raises(ValueError, match="batch_size"):
        chunk_tickers(["BBCA"], batch_size=0)

    sleeps: list[float] = []
    provider = FakeMarketProvider(fail_first_ohlcv=True)
    collector = MarketCollector(
        provider=provider,
        batch_size=2,
        max_retries=3,
        base_backoff_seconds=0.5,
        sleep_fn=sleeps.append,
    )

    ohlcv_df = collector.collect_ohlcv(
        ["BBCA", "BBRI", "BMRI"],
        start_date=date(2026, 11, 20),
        end_date=date(2026, 11, 27),
    )
    # Batch 1 (BBCA, BBRI) failed once then succeeded; Batch 2 (BMRI) single-ticker frame succeeded
    assert len(provider.ohlcv_calls) == 3
    assert len(sleeps) == 1
    assert sleeps[0] >= 0.5
    assert len(ohlcv_df) == 6
    assert set(ohlcv_df["ticker"]) == {"BBCA", "BBRI", "BMRI"}

    actions_df = collector.collect_dividends_and_splits(
        ["BBCA", "BMRI", "ASII"],
        start_date=date(2026, 1, 1),
    )
    assert len(actions_df) == 2
    assert set(actions_df["action_type"]) == {"CASH_DIVIDEND", "STOCK_SPLIT"}


def test_idx_collector_primary_and_playwright_fallback() -> None:
    class _BlockedPrimaryTransport:
        def __init__(self) -> None:
            self.calls = 0

        def fetch_json(
            self,
            url: str,
            *,
            params: Mapping[str, str | int] | None = None,
            timeout_seconds: float = 20.0,
        ) -> dict[str, Any]:
            assert timeout_seconds > 0
            self.calls += 1
            if "GetFinancialReport" in url:
                raise BotChallengeError("Cloudflare 403 challenge")
            if "GetAllAnnouncement" in url:
                raise RuntimeError("502 gateway timeout")
            return {
                "data": [
                    {
                        "KodeEmiten": "WSKT",
                        "NamaEmiten": "PT Waskita Karya Tbk",
                        "PapanPencatatan": "Pemantauan Khusus",
                        "NotasiKhusus": "E,L,X",
                        "Sektor": "Infrastructures",
                        "SubSektor": "Construction",
                    },
                    {
                        "KodeEmiten": "BBCA",
                        "NamaEmiten": "PT Bank Central Asia Tbk",
                        "PapanPencatatan": "Utama",
                        "NotasiKhusus": [],
                        "Sektor": "Financials",
                        "SubSektor": "Banks",
                    },
                ]
            }

    class _WorkingPlaywrightFallback:
        def __init__(self) -> None:
            self.calls = 0

        def fetch_json(
            self,
            url: str,
            *,
            params: Mapping[str, str | int] | None = None,
            timeout_seconds: float = 20.0,
        ) -> dict[str, Any]:
            assert timeout_seconds > 0
            self.calls += 1
            if "GetFinancialReport" in url:
                ticker = str((params or {}).get("kodeEmiten", "BBCA"))
                return {
                    "Results": [
                        {
                            "KodeEmiten": ticker,
                            "Report_Year": 2026,
                            "File_Modified": "2026-10-30",
                            "SalesAndRevenue": 50_000_000_000_000.0,
                            "ProfitLoss": 20_000_000_000_000.0,
                            "CashFlowsFromOperatingActivities": 22_000_000_000_000.0,
                            "Assets": 900_000_000_000_000.0,
                            "Liabilities": 750_000_000_000_000.0,
                            "Equity": 150_000_000_000_000.0,
                            "EarningsPerShare": 210.5,
                        }
                    ]
                }
            return {
                "Replies": [
                    {
                        "pengumuman": {
                            "Id": "ANN-001",
                            "Kode_Emiten": "WSKT",
                            "TglPengumuman": "2026-11-27T17:30:00",
                            "JudulPengumuman": "Informasi Permohonan PKPU Perseroan",
                        },
                        "attachments": [{"FullSavePath": "https://www.idx.co.id/doc/ann001.pdf"}],
                    }
                ]
            }

    primary = _BlockedPrimaryTransport()
    fallback = _WorkingPlaywrightFallback()
    collector = IdxCollector(
        primary_transport=primary,
        fallback_transport=fallback,
        max_retries=2,
        base_backoff_seconds=0.01,
        sleep_fn=lambda _: None,
    )

    fin_df = collector.collect_quarterly_financials(["BBCA"], fiscal_year=2026, fiscal_quarter=3)
    assert len(fin_df) == 1
    assert fin_df.iloc[0]["ticker"] == "BBCA"
    assert len(str(fin_df.iloc[0]["filing_hash"])) == 64

    disc_df = collector.collect_disclosures(
        ["WSKT"], from_date=date(2026, 11, 20), to_date=date(2026, 11, 28)
    )
    assert len(disc_df) == 1
    assert disc_df.iloc[0]["category"] == "PKPU_LITIGATION"
    assert disc_df.iloc[0]["source"] == "playwright"
    assert fallback.calls == 2

    mon_df = collector.collect_special_monitoring(as_of_date=date(2026, 11, 28))
    assert len(mon_df) == 2
    wskt_row = mon_df[mon_df["ticker"] == "WSKT"].iloc[0]
    assert bool(wskt_row["is_fca_monitoring"]) is True
    assert wskt_row["listing_board"] == "Watchlist"

    assert classify_disclosure_category("Pembagian Dividen Interim") == "DIVIDEND"
    assert classify_disclosure_category("Penyampaian Laporan Keuangan") == "FINANCIAL_REPORT"
    assert classify_disclosure_category("Informasi atau Fakta Material") == "MATERIAL_INFORMATION"
    assert classify_disclosure_category("Panggilan RUPS Tahunan") == "CORPORATE_ACTION"
    assert classify_disclosure_category("Perubahan Sekretaris Perusahaan") == "OTHER"
    assert len(compute_filing_hash("BBCA", "2026", "Q3")) == 64


def test_ingestion_runner_idempotent_bronze_writes_and_watermarks() -> None:
    mem_s3 = InMemoryS3Bucket()
    run_store = InMemoryRunStore()
    r2_cfg = R2StorageSettings(R2_BUCKET="arthala-lakehouse")
    bronze_writer = BronzeParquetWriter(settings=r2_cfg, s3_client=mem_s3)
    quarantine_writer = QuarantineWriter(settings=r2_cfg, s3_client=mem_s3)

    runner = IngestionRunner(
        run_store=run_store,
        bronze_writer=bronze_writer,
        quarantine_writer=quarantine_writer,
    )

    # First run (fixtures mode)
    first_summaries = runner.run_all(
        tickers=["BBCA", "BBRI", "ASII", "WSKT"],
        as_of_date=date(2026, 11, 28),
        fiscal_year=2026,
        fiscal_quarter=3,
        mode="fixtures",
    )
    assert len(first_summaries) == 5
    assert all(s.status == "SUCCESS" for s in first_summaries)
    assert run_store.get_latest_watermark("idx_ohlcv") == "2026-11-28"
    assert run_store.get_latest_watermark("idx_financials_raw") == "2026-Q3"

    # Verify exact canonical Bronze Parquet partition keys exist
    written_keys = {key for (_, key) in mem_s3.objects}
    assert "bronze/idx_ohlcv/dt=2026-11-28/part-000.parquet" in written_keys
    assert (
        "bronze/idx_financials_raw/fiscal_year=2026/fiscal_quarter=Q3/part-000.parquet"
        in written_keys
    )
    assert "bronze/idx_dividends_raw/year=2026/part-000.parquet" in written_keys
    assert "bronze/idx_disclosures_raw/dt=2026-11-28/part-000.parquet" in written_keys
    assert "bronze/idx_special_monitoring/dt=2026-11-28/part-000.parquet" in written_keys

    counts_after_run1 = {
        key: len(pd.read_parquet(io.BytesIO(payload)))
        for (_, key), payload in mem_s3.objects.items()
    }

    # Second run on the exact same date/quarter MUST be 100% idempotent (zero duplicate rows!)
    second_summaries = runner.run_all(
        tickers=["BBCA", "BBRI", "ASII", "WSKT"],
        as_of_date=date(2026, 11, 28),
        fiscal_year=2026,
        fiscal_quarter=3,
        mode="fixtures",
    )
    assert all(s.status == "SUCCESS" for s in second_summaries)

    counts_after_run2 = {
        key: len(pd.read_parquet(io.BytesIO(payload)))
        for (_, key), payload in mem_s3.objects.items()
    }
    assert counts_after_run2 == counts_after_run1


def test_local_endpoint_safety_guardrail_and_postgres_run_store(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    safe_cfg = IngestionSettings(
        DATABASE_URL="postgresql://arthala:password@localhost:5432/arthala",
        R2_ENDPOINT_URL="http://localhost:9000",
    )
    assert_local_endpoints(safe_cfg)

    unsafe_db_cfg = IngestionSettings(
        DATABASE_URL="postgresql://u@ep-arthala.aws.neon.tech/neondb",
        R2_ENDPOINT_URL="http://localhost:9000",
    )
    with pytest.raises(RuntimeError, match="DATABASE_URL points to a non-local host"):
        assert_local_endpoints(unsafe_db_cfg)

    unsafe_r2_cfg = IngestionSettings(
        DATABASE_URL="postgresql://arthala:password@localhost:5432/arthala",
        R2_ENDPOINT_URL="https://s3.us-east-005.backblazeb2.com",
    )
    with pytest.raises(RuntimeError, match="R2_ENDPOINT_URL points to a non-local host"):
        assert_local_endpoints(unsafe_r2_cfg)

    # Test PostgresPipelineRunStore SQL calls via monkeypatched psycopg.connect
    executed: list[tuple[str, tuple[Any, ...]]] = []

    class _FakeCur:
        def __enter__(self) -> _FakeCur:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def execute(self, sql: str, params: tuple[Any, ...]) -> None:
            executed.append((sql, params))

        def fetchone(self) -> tuple[str]:
            if len(executed) == 1:
                return ("2026-11-27",)
            return ("uuid-run-1",)

    class _FakeConn:
        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def cursor(self) -> _FakeCur:
            return _FakeCur()

    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: _FakeConn())
    store = PostgresPipelineRunStore(safe_cfg.database_url)
    assert store.get_latest_watermark("idx_ohlcv") == "2026-11-27"
    rid = store.start_run("idx_ohlcv")
    assert rid == "uuid-run-1"
    store.finish_run(
        rid,
        status="SUCCESS",
        rows_processed=10,
        rows_quarantined=0,
        watermark_value="2026-11-28",
    )
    assert len(executed) == 3


def test_curl_cffi_transport_and_yfinance_provider_adapters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import curl_cffi.requests as curl_requests
    import yfinance as yf

    class _FakeCurlResp:
        def __init__(self, status_code: int, text: str) -> None:
            self.status_code = status_code
            self.text = text

    responses = [
        _FakeCurlResp(200, '{"Results": [{"KodeEmiten": "BBCA"}]}'),
        _FakeCurlResp(403, "Forbidden"),
        _FakeCurlResp(200, "<!DOCTYPE html><html>challenge</html>"),
        _FakeCurlResp(500, "Internal Error"),
    ]

    def _fake_get(*args: Any, **kwargs: Any) -> _FakeCurlResp:
        return responses.pop(0)

    monkeypatch.setattr(curl_requests, "get", _fake_get)
    transport = CurlCffiTransport()

    ok_json = transport.fetch_json("https://www.idx.co.id/primary/test", params={"a": 1})
    assert ok_json["Results"][0]["KodeEmiten"] == "BBCA"

    with pytest.raises(BotChallengeError, match="403"):
        transport.fetch_json("https://www.idx.co.id/primary/test")

    with pytest.raises(BotChallengeError, match="HTML challenge"):
        transport.fetch_json("https://www.idx.co.id/primary/test")

    with pytest.raises(RuntimeError, match="HTTP 500"):
        transport.fetch_json("https://www.idx.co.id/primary/test")

    # YFinanceMarketProvider adapter test
    idx = pd.DatetimeIndex(["2026-11-27"])
    sample_dl = pd.DataFrame(
        {
            "Open": [9800.0],
            "High": [9900.0],
            "Low": [9750.0],
            "Close": [9850.0],
            "Volume": [10_000_000],
        },
        index=idx,
    )
    monkeypatch.setattr(yf, "download", lambda **kw: sample_dl)

    class _FakeTicker:
        def __init__(self, sym: str) -> None:
            assert sym.endswith(".JK")
            self.dividends = pd.Series([250.0], index=pd.DatetimeIndex(["2026-11-10"]))
            self.splits = pd.Series([2.0], index=pd.DatetimeIndex(["2026-11-15"]))

    monkeypatch.setattr(yf, "Ticker", _FakeTicker)

    yf_provider = YFinanceMarketProvider()
    dl_df = yf_provider.fetch_ohlcv_batch(
        ["BBCA.JK"], start_date=date(2026, 11, 20), end_date=date(2026, 11, 27)
    )
    assert len(dl_df) == 1
    divs, splits = yf_provider.fetch_ticker_actions("BBCA.JK", start_date=date(2026, 1, 1))
    assert len(divs) == 1
    assert len(splits) == 1


def test_runner_auto_fallback_partial_quarantine_and_cli(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mem_s3 = InMemoryS3Bucket()
    run_store = InMemoryRunStore()
    r2_cfg = R2StorageSettings(R2_BUCKET="arthala-lakehouse")
    bronze_writer = BronzeParquetWriter(settings=r2_cfg, s3_client=mem_s3)
    quarantine_writer = QuarantineWriter(settings=r2_cfg, s3_client=mem_s3)

    class _FailingMarket(MarketCollector):
        def collect_ohlcv(self, *args: Any, **kwargs: Any) -> pd.DataFrame:
            raise ConnectionError("offline sandbox")

        def collect_dividends_and_splits(self, *args: Any, **kwargs: Any) -> pd.DataFrame:
            return pd.DataFrame()

    class _FailingIdx(IdxCollector):
        def collect_quarterly_financials(self, *args: Any, **kwargs: Any) -> pd.DataFrame:
            raise ConnectionError("offline sandbox")

        def collect_disclosures(self, *args: Any, **kwargs: Any) -> pd.DataFrame:
            raise ConnectionError("offline sandbox")

        def collect_special_monitoring(self, *args: Any, **kwargs: Any) -> pd.DataFrame:
            # Return 1 valid row and 1 malformed row to verify PARTIAL + quarantine write
            return pd.DataFrame(
                [
                    {
                        "ticker": "BBCA",
                        "company_name": "PT Bank Central Asia Tbk",
                        "as_of_date": "2026-11-28",
                        "listing_board": "Main",
                        "special_notations": "[]",
                        "is_fca_monitoring": False,
                        "sector": "Financials",
                        "sub_sector": "Banks",
                    },
                    {
                        "ticker": "bad!",
                        "company_name": "",
                        "as_of_date": "2026-11-28",
                        "listing_board": "InvalidBoard",
                        "special_notations": "[]",
                        "is_fca_monitoring": False,
                        "sector": None,
                        "sub_sector": None,
                    },
                ]
            )

    runner = IngestionRunner(
        run_store=run_store,
        bronze_writer=bronze_writer,
        quarantine_writer=quarantine_writer,
        market_collector=_FailingMarket(),
        idx_collector=_FailingIdx(),
    )
    summaries = runner.run_all(
        tickers=["BBCA", "WSKT"],
        as_of_date=date(2026, 11, 28),
        fiscal_year=2026,
        fiscal_quarter=3,
        mode="auto",
    )
    mon_summary = next(s for s in summaries if s.pipeline_name == "idx_special_monitoring")
    assert mon_summary.status == "PARTIAL"
    assert mon_summary.rows_valid == 1
    assert mon_summary.rows_quarantined == 1
    assert mon_summary.quarantine_key is not None

    # Test CLI main() wired with fake run store and fake S3
    monkeypatch.setattr(
        "pipelines.ingestion.runner.PostgresPipelineRunStore",
        lambda db_url: run_store,
    )
    monkeypatch.setattr(
        "pipelines.ingestion.runner.BronzeParquetWriter",
        lambda settings: bronze_writer,
    )
    monkeypatch.setattr(
        "pipelines.ingestion.runner.QuarantineWriter",
        lambda settings: quarantine_writer,
    )
    assert load_ingestion_settings("local").app_env in {"local", "ci"}
    exit_code = runner_main(["--env", "local", "--mode", "fixtures", "--tickers", "BBCA,ASII"])
    assert exit_code == 0


def test_yfinance_financials_fallback_ytd_normalization_and_fixture_date_clamp() -> None:
    """Verify yfinance multi-quarter/annual fallback passes Pandera & fixture dates never leak."""
    # 1. Fixture filing_date clamp regression test (Q4 on Dec 23 must never emit Dec 28)
    clamped_df = build_fixture_financials(
        ["BBCA", "WSKT"],
        fiscal_year=2026,
        fiscal_quarter=4,
        as_of_date=date(2026, 12, 23),
    )
    assert all(str(d) <= "2026-12-23" for d in clamped_df["filing_date"])

    # 2. Synthetic Yahoo Finance quarterly (Q1, Q2, Q3) + annual (FY2025 Q4) statements
    q1 = pd.Timestamp("2026-03-31")
    q2 = pd.Timestamp("2026-06-30")
    q3 = pd.Timestamp("2026-09-30")
    fy25 = pd.Timestamp("2025-12-31")

    q_inc = pd.DataFrame(
        {
            q1: [25e12, 13e12, 16e12, 123e9],
            q2: [26e12, 14e12, 17e12, 123e9],
            q3: [27e12, 14.2e12, 18e12, 123e9],
        },
        index=["Total Revenue", "Net Income", "Pretax Income", "Basic Average Shares"],
    )
    q_bal = pd.DataFrame(
        {
            q1: [1400e12, 245e12, 90e12, 180e12],
            q2: [1425e12, 252e12, 92e12, 188e12],
            q3: [1450e12, 260e12, 95e12, 195e12],
        },
        index=[
            "Total Assets",
            "Stockholders Equity",
            "Cash And Cash Equivalents",
            "Retained Earnings",
        ],
    )
    q_cf = pd.DataFrame(
        {q1: [15e12], q2: [16e12], q3: [15.5e12]},
        index=["Operating Cash Flow"],
    )
    a_inc = pd.DataFrame(
        {fy25: [100e12, 52e12, 65e12, 123e9]},
        index=["Total Revenue", "Net Income", "Pretax Income", "Basic Average Shares"],
    )
    a_bal = pd.DataFrame(
        {fy25: [1380e12, 240e12, 85e12, 175e12]},
        index=[
            "Total Assets",
            "Stockholders Equity",
            "Cash And Cash Equivalents",
            "Retained Earnings",
        ],
    )
    a_cf = pd.DataFrame({fy25: [58e12]}, index=["Operating Cash Flow"])

    raw = RawYFinanceFinancials(
        quarterly_income=q_inc,
        quarterly_balance=q_bal,
        quarterly_cashflow=q_cf,
        annual_income=a_inc,
        annual_balance=a_bal,
        annual_cashflow=a_cf,
        info={"financialCurrency": "IDR", "sharesOutstanding": 123_275_000_000},
    )
    rows = normalize_yfinance_financials("BBCA", raw, as_of_date=date(2026, 12, 23))
    assert len(rows) == 4
    by_q = {(r["fiscal_year"], r["fiscal_quarter"]): r for r in rows}

    # Annual 2025 Q4 uses full-year numbers verbatim; 2026 Q3 accumulates Q1+Q2+Q3 YTD!
    assert by_q[(2025, 4)]["revenue_idr"] == 100e12
    assert by_q[(2026, 3)]["revenue_idr"] == 78e12
    assert by_q[(2026, 3)]["net_income_idr"] == 41.2e12
    assert by_q[(2026, 3)]["operating_cf_idr"] == 46.5e12
    # Liabilities derived cleanly for banks without explicit Total Liabilities row
    assert by_q[(2026, 3)]["total_liabilities_idr"] == 1190e12
    assert all(str(r["filing_date"]) <= "2026-12-23" for r in rows)

    validated = FinancialReportSchema.validate(pd.DataFrame(rows))
    assert len(validated) == 4

    # 3. Verify MarketCollector.collect_financials_fallback + IngestionRunner IDX->yfinance chain
    class _StubYFinanceFinancialsProvider:
        def fetch_ohlcv_batch(
            self,
            yahoo_symbols: Sequence[str],
            *,
            start_date: date,
            end_date: date,
        ) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_ticker_actions(
            self,
            yahoo_symbol: str,
            *,
            start_date: date,
        ) -> tuple[pd.Series[float], pd.Series[float]]:
            return pd.Series(dtype=float), pd.Series(dtype=float)

        def fetch_ticker_financials(self, yahoo_symbol: str) -> RawYFinanceFinancials:
            return raw

    collector = MarketCollector(provider=_StubYFinanceFinancialsProvider(), sleep_fn=lambda _: None)
    fin_df = collector.collect_financials_fallback(["BBCA"], as_of_date=date(2026, 12, 23))
    assert len(fin_df) == 4

    s3 = InMemoryS3Bucket()
    run_store = InMemoryRunStore()
    r2_cfg = R2StorageSettings(R2_BUCKET="arthala-test")

    class _BlockedIdx(IdxCollector):
        def collect_quarterly_financials(
            self,
            tickers: Sequence[str],
            *,
            fiscal_year: int,
            fiscal_quarter: int,
        ) -> pd.DataFrame:
            raise BotChallengeError("403 Cloudflare block")

        def collect_disclosures(
            self,
            tickers: Sequence[str],
            *,
            from_date: date,
            to_date: date | None = None,
        ) -> pd.DataFrame:
            raise BotChallengeError("403 Cloudflare block")

        def collect_special_monitoring(self, *, as_of_date: date | None = None) -> pd.DataFrame:
            raise BotChallengeError("403 Cloudflare block")

    runner = IngestionRunner(
        run_store=run_store,
        bronze_writer=BronzeParquetWriter(settings=r2_cfg, s3_client=s3),
        quarantine_writer=QuarantineWriter(settings=r2_cfg, s3_client=s3),
        market_collector=collector,
        idx_collector=_BlockedIdx(sleep_fn=lambda _: None),
    )
    summaries = runner.run_all(
        tickers=["BBCA"],
        as_of_date=date(2026, 12, 23),
        mode="auto",
    )
    fin_summary = next(s for s in summaries if s.pipeline_name == "idx_financials_raw")
    assert fin_summary.status == "SUCCESS"
    assert fin_summary.rows_valid == 4
    assert fin_summary.rows_quarantined == 0
    assert fin_summary.watermark_value == "2026-Q3"

    # 4. Verify PSAK 2 direct-method operating cash flow extraction ('... Direct')
    q_cf_direct = pd.DataFrame(
        {q1: [11e12], q2: [12e12], q3: [13e12]},
        index=["Cash Flowsfromusedin Operating Activities Direct"],
    )
    a_cf_direct = pd.DataFrame(
        {fy25: [48e12]},
        index=["Cash Flowsfromusedin Operating Activities Direct"],
    )
    raw_direct = RawYFinanceFinancials(
        quarterly_income=q_inc,
        quarterly_balance=q_bal,
        quarterly_cashflow=q_cf_direct,
        annual_income=a_inc,
        annual_balance=a_bal,
        annual_cashflow=a_cf_direct,
        info={"financialCurrency": "IDR", "sharesOutstanding": 123_275_000_000},
    )
    direct_rows = normalize_yfinance_financials("ASII", raw_direct, as_of_date=date(2026, 12, 25))
    direct_by_q = {(r["fiscal_year"], r["fiscal_quarter"]): r for r in direct_rows}
    assert direct_by_q[(2025, 4)]["operating_cf_idr"] == 48e12
    assert direct_by_q[(2026, 3)]["operating_cf_idr"] == 36e12

    # 5. Verify holiday/same-day OHLCV lookback stays >= 10 days & uses actual max(trade_date)
    captured_windows: list[tuple[date, date]] = []

    class _HolidayAwareMarketProvider:
        def fetch_ohlcv_batch(
            self,
            yahoo_symbols: Sequence[str],
            *,
            start_date: date,
            end_date: date,
        ) -> pd.DataFrame:
            captured_windows.append((start_date, end_date))
            # Return latest trading day Dec 23 when lookback covers Dec 15..25 (Christmas closed)
            idx = pd.DatetimeIndex(["2026-12-23"])
            return pd.DataFrame(
                {
                    "Open": [5925.0],
                    "High": [6000.0],
                    "Low": [5900.0],
                    "Close": [5950.0],
                    "Adj Close": [5950.0],
                    "Volume": [97_000_000],
                },
                index=idx,
            )

        def fetch_ticker_actions(
            self,
            yahoo_symbol: str,
            *,
            start_date: date,
        ) -> tuple[pd.Series[float], pd.Series[float]]:
            return pd.Series(dtype=float), pd.Series(dtype=float)

        def fetch_ticker_financials(self, yahoo_symbol: str) -> RawYFinanceFinancials:
            return raw_direct

    holiday_runs = InMemoryRunStore()
    seed_rid = holiday_runs.start_run("idx_ohlcv")
    holiday_runs.finish_run(
        seed_rid,
        status="SUCCESS",
        rows_processed=8,
        rows_quarantined=0,
        watermark_value="2026-12-25",
    )
    holiday_runner = IngestionRunner(
        run_store=holiday_runs,
        bronze_writer=BronzeParquetWriter(settings=r2_cfg, s3_client=InMemoryS3Bucket()),
        quarantine_writer=QuarantineWriter(settings=r2_cfg, s3_client=InMemoryS3Bucket()),
        market_collector=MarketCollector(
            provider=_HolidayAwareMarketProvider(), sleep_fn=lambda _: None
        ),
        idx_collector=_BlockedIdx(sleep_fn=lambda _: None),
    )
    holiday_summaries = holiday_runner.run_all(
        tickers=["BBCA"],
        as_of_date=date(2026, 12, 25),
        mode="auto",
    )
    assert captured_windows == [(date(2026, 12, 15), date(2026, 12, 25))]
    ohlcv_sum = next(s for s in holiday_summaries if s.pipeline_name == "idx_ohlcv")
    assert ohlcv_sum.watermark_value == "2026-12-23"

    # 6. Verify OHLCV backfill widens price + dividend windows without hammering disclosures
    backfill_div_starts: list[date] = []
    backfill_disc_windows: list[tuple[date, date | None]] = []

    class _BackfillMarketProvider(_HolidayAwareMarketProvider):
        def fetch_ticker_actions(
            self,
            yahoo_symbol: str,
            *,
            start_date: date,
        ) -> tuple[pd.Series[float], pd.Series[float]]:
            backfill_div_starts.append(start_date)
            return pd.Series(dtype=float), pd.Series(dtype=float)

    class _CapturingBlockedIdx(_BlockedIdx):
        def collect_disclosures(
            self,
            tickers: Sequence[str],
            *,
            from_date: date,
            to_date: date | None = None,
        ) -> pd.DataFrame:
            backfill_disc_windows.append((from_date, to_date))
            raise RuntimeError("IDX 403 blocked")

    captured_windows.clear()
    backfill_runner = IngestionRunner(
        run_store=holiday_runs,
        bronze_writer=BronzeParquetWriter(settings=r2_cfg, s3_client=InMemoryS3Bucket()),
        quarantine_writer=QuarantineWriter(settings=r2_cfg, s3_client=InMemoryS3Bucket()),
        market_collector=MarketCollector(
            provider=_BackfillMarketProvider(), sleep_fn=lambda _: None
        ),
        idx_collector=_CapturingBlockedIdx(sleep_fn=lambda _: None),
    )
    backfill_runner.run_all(
        tickers=["BBCA"],
        as_of_date=date(2026, 12, 25),
        mode="auto",
        ohlcv_lookback_days=550,
    )
    expected_backfill_start = date(2026, 12, 25) - timedelta(days=550)
    assert captured_windows == [(expected_backfill_start, date(2026, 12, 25))]
    assert backfill_div_starts == [date(2024, 1, 1)]
    # Disclosures stay bounded to the normal 10-day incremental window even during 550d backfill.
    assert backfill_disc_windows == [(date(2026, 12, 15), date(2026, 12, 25))]


def test_idx_dividend_fiscal_year_and_business_day_dates() -> None:
    """Verify IDX RUPST/interim FY inference and Mon-Fri cum/recording/payment dates."""
    # Real 2024-2026 IDX dividend schedule edge cases across tracked issuers:
    bbca_2026 = [date(2026, 3, 30), date(2026, 6, 17), date(2026, 8, 31), date(2026, 11, 30)]
    assert infer_idx_dividend_fiscal_year(date(2026, 3, 30), ticker_ex_dates=bbca_2026) == 2025
    assert infer_idx_dividend_fiscal_year(date(2026, 6, 17), ticker_ex_dates=bbca_2026) == 2026
    assert infer_idx_dividend_fiscal_year(date(2026, 8, 31), ticker_ex_dates=bbca_2026) == 2026
    assert infer_idx_dividend_fiscal_year(date(2026, 11, 30), ticker_ex_dates=bbca_2026) == 2026
    assert infer_idx_dividend_fiscal_year(date(2025, 12, 3), ticker_ex_dates=[]) == 2025

    # June / early-July primary RUPST finals (no prior Mar-May dividend in that calendar year)
    unvr_2026 = [date(2026, 6, 15), date(2026, 12, 14)]
    unvr_2024 = [date(2024, 7, 1), date(2024, 12, 5)]
    assert (
        infer_idx_dividend_fiscal_year(date(2026, 6, 18), ticker_ex_dates=[date(2026, 6, 18)])
        == 2025
    )
    assert infer_idx_dividend_fiscal_year(date(2026, 6, 15), ticker_ex_dates=unvr_2026) == 2025
    assert infer_idx_dividend_fiscal_year(date(2026, 12, 14), ticker_ex_dates=unvr_2026) == 2026
    assert infer_idx_dividend_fiscal_year(date(2024, 7, 1), ticker_ex_dates=unvr_2024) == 2023

    # Late-December interims settling in early January belong to prior fiscal year
    bmri_2026 = [date(2026, 1, 6), date(2026, 5, 11)]
    bbri_2024 = [date(2024, 1, 2), date(2024, 3, 14)]
    assert infer_idx_dividend_fiscal_year(date(2026, 1, 6), ticker_ex_dates=bmri_2026) == 2025
    assert infer_idx_dividend_fiscal_year(date(2026, 5, 11), ticker_ex_dates=bmri_2026) == 2025
    assert infer_idx_dividend_fiscal_year(date(2024, 1, 2), ticker_ex_dates=bbri_2024) == 2023

    class _DividendProvider:
        def fetch_ohlcv_batch(
            self,
            yahoo_symbols: Sequence[str],
            *,
            start_date: date,
            end_date: date,
        ) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_ticker_actions(
            self,
            yahoo_symbol: str,
            *,
            start_date: date,
        ) -> tuple[pd.Series[float], pd.Series[float]]:
            if yahoo_symbol == "BBCA.JK":
                divs = pd.Series(
                    [55.0, 281.0, 20.0, 25.0, 35.0],
                    index=pd.to_datetime(
                        ["2025-12-03", "2026-03-30", "2026-06-17", "2026-08-31", "2026-11-30"]
                    ),
                )
            else:
                divs = pd.Series(
                    [223.17],
                    index=pd.to_datetime(["2026-06-18"]),
                )
            return divs, pd.Series(dtype=float)

        def fetch_ticker_financials(self, yahoo_symbol: str) -> RawYFinanceFinancials:
            raise NotImplementedError

    collector = MarketCollector(provider=_DividendProvider(), sleep_fn=lambda _: None)
    df = collector.collect_dividends_and_splits(["BBCA", "TLKM"], start_date=date(2025, 1, 1))
    rows_by_key = {(r["ticker"], r["ex_date"]): r for r in df.to_dict(orient="records")}

    # BBCA Rp281 (Monday ex-date 2026-03-30) -> FY 2025 & Friday cum-date 2026-03-27
    bbca_final = rows_by_key[("BBCA", "2026-03-30")]
    assert bbca_final["fiscal_year"] == 2025.0
    assert bbca_final["cum_date"] == "2026-03-27"
    assert bbca_final["recording_date"] == "2026-03-31"

    # BBCA Rp20 (June 2026 after March final) -> FY 2026 Q1 interim
    assert rows_by_key[("BBCA", "2026-06-17")]["fiscal_year"] == 2026.0
    assert rows_by_key[("BBCA", "2026-11-30")]["cum_date"] == "2026-11-27"

    # TLKM Rp223.17 (June 2026 primary RUPST final) -> FY 2025
    assert rows_by_key[("TLKM", "2026-06-18")]["fiscal_year"] == 2025.0

    # Every cum_date, recording_date, and payment_date must be Mon-Fri (weekday < 5)
    for rec in df.to_dict(orient="records"):
        for col in ("cum_date", "recording_date", "payment_date"):
            assert date.fromisoformat(str(rec[col])).weekday() < 5, (
                f"{rec['ticker']} {col}={rec[col]} fell on a weekend"
            )


def test_yfinance_financials_fallback_retries_transient_empty_ticker_frames() -> None:
    """Verify transient empty Yahoo statements (e.g. rate-limited WSKT) retry with backoff."""
    fy24 = pd.Timestamp("2024-12-31")
    valid_raw = RawYFinanceFinancials(
        quarterly_income=pd.DataFrame(),
        quarterly_balance=pd.DataFrame(),
        quarterly_cashflow=pd.DataFrame(),
        annual_income=pd.DataFrame(
            {fy24: [10.7e12, -2.59e12, -0.9e12, 28.8e9]},
            index=["Total Revenue", "Net Income", "EBIT", "Basic Average Shares"],
        ),
        annual_balance=pd.DataFrame(
            {fy24: [77.2e12, 2.8e12, 69.3e12, 1.1e12, -14.0e12]},
            index=[
                "Total Assets",
                "Stockholders Equity",
                "Total Liabilities Net Minority Interest",
                "Cash And Cash Equivalents",
                "Retained Earnings",
            ],
        ),
        annual_cashflow=pd.DataFrame({fy24: [-1.1e12]}, index=["Operating Cash Flow"]),
        info={"financialCurrency": "IDR"},
    )
    empty_raw = RawYFinanceFinancials(
        quarterly_income=pd.DataFrame(),
        quarterly_balance=pd.DataFrame(),
        quarterly_cashflow=pd.DataFrame(),
        annual_income=pd.DataFrame(),
        annual_balance=pd.DataFrame(),
        annual_cashflow=pd.DataFrame(),
        info={},
    )
    attempts: dict[str, int] = {"WSKT.JK": 0, "ZZZZ.JK": 0}

    class _FlakyFinancialsProvider:
        def fetch_ohlcv_batch(
            self,
            yahoo_symbols: Sequence[str],
            *,
            start_date: date,
            end_date: date,
        ) -> pd.DataFrame:
            return pd.DataFrame()

        def fetch_ticker_actions(
            self,
            yahoo_symbol: str,
            *,
            start_date: date,
        ) -> tuple[pd.Series[float], pd.Series[float]]:
            return pd.Series(dtype=float), pd.Series(dtype=float)

        def fetch_ticker_financials(self, yahoo_symbol: str) -> RawYFinanceFinancials:
            attempts[yahoo_symbol] = attempts.get(yahoo_symbol, 0) + 1
            if yahoo_symbol == "WSKT.JK" and attempts[yahoo_symbol] >= 2:
                return valid_raw
            return empty_raw

    sleep_calls: list[float] = []
    collector = MarketCollector(
        provider=_FlakyFinancialsProvider(),
        max_retries=3,
        base_backoff_seconds=0.01,
        sleep_fn=sleep_calls.append,
    )
    df = collector.collect_financials_fallback(
        ["WSKT", "ZZZZ"],
        as_of_date=date(2026, 12, 26),
    )

    assert attempts["WSKT.JK"] == 2
    assert attempts["ZZZZ.JK"] == 3
    assert len(df) == 1
    assert df.iloc[0]["ticker"] == "WSKT"
    assert df.iloc[0]["fiscal_year"] == 2024
    assert df.iloc[0]["cash_and_equivalents_idr"] == 1.1e12
    assert len(sleep_calls) >= 3
