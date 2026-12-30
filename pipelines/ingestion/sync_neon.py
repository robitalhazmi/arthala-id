"""Idempotent Gold & Silver Lakehouse -> Neon Serverless Postgres bulk upsert job.

Implements Task 1.4 (``docs/Task.md``) & Section 5.3 of ``docs/Implementation_Plan.md``:
- Enforces localhost safety guardrails when ``--env local`` is passed (``AGENTS.md`` §2.3).
- Prefers ``DATABASE_URL_UNPOOLED`` for bulk ETL writes and sets ``prepare_threshold=None``
  for compatibility with Neon PgBouncer transaction pooling (``neon-postgres`` skill).
- Reads Silver & Gold datasets from DuckDB (``pipelines/dbt/arthala_<env>.duckdb``) or
  directly from S3/B2/R2/MinIO Parquet partitions (``--source auto|duckdb|s3``).
- Performs idempotent ``INSERT ... ON CONFLICT DO UPDATE`` bulk upserts into:
  1. ``dim_tickers``
  2. ``fct_quarterly_financials``
  3. ``fct_dividend_calendar``
  4. ``mart_screener_latest`` (preserving active Phase 2 ML scores & SHAP explanations
     when syncing Phase 1 ``rule-baseline-v0`` snapshots)
- Records execution telemetry and ``as_of_date`` high-watermarks in ``pipeline_runs``.
"""

from __future__ import annotations

import argparse
import io
import json
import math
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal, Protocol

import boto3
import duckdb
import pandas as pd
import psycopg
import structlog
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
from dotenv import dotenv_values
from prometheus_client import Counter
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from pipelines.ingestion.contracts import R2StorageSettings
from pipelines.ingestion.market_collector import normalize_idx_ticker
from pipelines.ingestion.runner import PipelineRunStoreProtocol, PostgresPipelineRunStore

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

PIPELINE_NAME_NEON_SYNC = "gold_to_neon_sync"
BASELINE_MODEL_VERSION = "rule-baseline-v0"

NEON_SYNC_ROWS_UPSERTED_TOTAL = Counter(
    "neon_sync_rows_upserted_total",
    "Total rows upserted into Neon / local Postgres serving tables",
    labelnames=("table",),
)


class NeonSyncSettings(BaseSettings):
    """Settings for syncing Silver/Gold Lakehouse outputs into Neon / local Postgres."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = Field(default="local", alias="APP_ENV")
    database_url: str = Field(
        default="postgresql://arthala:password@localhost:5432/arthala",
        alias="DATABASE_URL",
    )
    database_url_unpooled: str = Field(default="", alias="DATABASE_URL_UNPOOLED")
    dbt_duckdb_path: str = Field(default="", alias="DBT_DUCKDB_PATH")
    r2_endpoint_url: str = Field(default="http://localhost:9000", alias="R2_ENDPOINT_URL")
    r2_access_key_id: str = Field(default="arthala", alias="R2_ACCESS_KEY_ID")
    r2_secret_access_key: str = Field(default="password", alias="R2_SECRET_ACCESS_KEY")
    r2_bucket: str = Field(default="arthala-lakehouse", alias="R2_BUCKET")
    r2_region: str = Field(default="auto", alias="R2_REGION")

    def resolved_postgres_url(self) -> str:
        """Prefer direct/unpooled Neon connection for bulk ETL upserts when available."""
        direct = self.database_url_unpooled.strip()
        return direct if direct else self.database_url.strip()

    def to_r2_storage_settings(self) -> R2StorageSettings:
        """Build ``R2StorageSettings`` for S3 Parquet fallback reads."""
        return R2StorageSettings(
            R2_ENDPOINT_URL=self.r2_endpoint_url,
            R2_ACCESS_KEY_ID=self.r2_access_key_id,
            R2_SECRET_ACCESS_KEY=self.r2_secret_access_key,
            R2_BUCKET=self.r2_bucket,
            R2_REGION=self.r2_region,
        )


@dataclass(frozen=True, slots=True)
class LakehouseServingBundle:
    """In-memory bundle of the 4 Silver/Gold datasets synced into Neon Postgres."""

    dim_tickers: pd.DataFrame
    fct_quarterly_financials: pd.DataFrame
    fct_corporate_actions: pd.DataFrame
    mart_screener_snapshot: pd.DataFrame


@dataclass(frozen=True, slots=True)
class NeonSyncSummary:
    """Execution summary returned by ``NeonSyncRunner.sync_all``."""

    run_id: str
    status: Literal["SUCCESS", "FAILED"]
    tickers_upserted: int
    financials_upserted: int
    dividends_upserted: int
    screener_upserted: int
    watermark_value: str | None

    @property
    def total_rows_upserted(self) -> int:
        """Total serving rows upserted across all 4 tables."""
        return (
            self.tickers_upserted
            + self.financials_upserted
            + self.dividends_upserted
            + self.screener_upserted
        )


class LakehouseSourceReaderProtocol(Protocol):
    """Protocol for loading Silver & Gold tables from DuckDB or S3 Parquet."""

    def load_serving_bundle(self) -> LakehouseServingBundle: ...


class S3ListGetProtocol(Protocol):
    """Minimal S3 client protocol for listing and reading Parquet objects."""

    def list_objects_v2(self, *, Bucket: str, Prefix: str) -> dict[str, Any]: ...  # noqa: N803

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]: ...  # noqa: N803


class NeonBatchWriterProtocol(Protocol):
    """Database writer interface for idempotent bulk serving upserts."""

    def upsert_dim_tickers(self, rows: Sequence[tuple[Any, ...]]) -> int: ...

    def upsert_quarterly_financials(self, rows: Sequence[tuple[Any, ...]]) -> int: ...

    def upsert_dividend_calendar(self, rows: Sequence[tuple[Any, ...]]) -> int: ...

    def upsert_screener_latest(self, rows: Sequence[tuple[Any, ...]]) -> int: ...


SQL_UPSERT_DIM_TICKERS = """
INSERT INTO dim_tickers (
    ticker,
    company_name,
    sector,
    sub_sector,
    listing_board,
    special_notations,
    is_active,
    updated_at
)
VALUES (%s, %s, %s, %s, %s, %s, %s, NOW())
ON CONFLICT (ticker) DO UPDATE SET
    company_name = EXCLUDED.company_name,
    sector = EXCLUDED.sector,
    sub_sector = EXCLUDED.sub_sector,
    listing_board = EXCLUDED.listing_board,
    special_notations = EXCLUDED.special_notations,
    is_active = EXCLUDED.is_active,
    updated_at = NOW();
"""

SQL_ENSURE_QUARTERLY_FINANCIALS_CASH_COL = (
    "ALTER TABLE fct_quarterly_financials "
    "ADD COLUMN IF NOT EXISTS cash_and_equivalents_idr NUMERIC(20, 2);"
)

SQL_UPSERT_QUARTERLY_FINANCIALS = """
INSERT INTO fct_quarterly_financials (
    ticker,
    fiscal_year,
    fiscal_quarter,
    revenue_idr,
    net_income_idr,
    operating_cf_idr,
    total_assets_idr,
    total_liabilities_idr,
    total_equity_idr,
    short_term_debt_idr,
    cash_and_equivalents_idr,
    eps,
    filing_date
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (ticker, fiscal_year, fiscal_quarter) DO UPDATE SET
    revenue_idr = EXCLUDED.revenue_idr,
    net_income_idr = EXCLUDED.net_income_idr,
    operating_cf_idr = EXCLUDED.operating_cf_idr,
    total_assets_idr = EXCLUDED.total_assets_idr,
    total_liabilities_idr = EXCLUDED.total_liabilities_idr,
    total_equity_idr = EXCLUDED.total_equity_idr,
    short_term_debt_idr = EXCLUDED.short_term_debt_idr,
    cash_and_equivalents_idr = COALESCE(
        EXCLUDED.cash_and_equivalents_idr,
        fct_quarterly_financials.cash_and_equivalents_idr
    ),
    eps = EXCLUDED.eps,
    filing_date = EXCLUDED.filing_date;
"""

SQL_ENSURE_DIVIDEND_CUT_PROB_COL = (
    "ALTER TABLE fct_dividend_calendar ADD COLUMN IF NOT EXISTS dividend_cut_prob NUMERIC(6, 5);"
)

SQL_PRUNE_SHIFTED_DIVIDEND_CUM_DATE = """
DELETE FROM fct_dividend_calendar
WHERE ticker = %s
  AND ex_date = %s
  AND dividend_per_share = %s
  AND cum_date <> %s;
"""

SQL_UPSERT_DIVIDEND_CALENDAR = """
INSERT INTO fct_dividend_calendar (
    ticker,
    fiscal_year,
    dividend_per_share,
    currency,
    cum_date,
    ex_date,
    recording_date,
    payment_date,
    payout_ratio_pct,
    dividend_safety_tier
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (ticker, cum_date, dividend_per_share) DO UPDATE SET
    fiscal_year = COALESCE(EXCLUDED.fiscal_year, fct_dividend_calendar.fiscal_year),
    currency = EXCLUDED.currency,
    ex_date = COALESCE(EXCLUDED.ex_date, fct_dividend_calendar.ex_date),
    recording_date = COALESCE(EXCLUDED.recording_date, fct_dividend_calendar.recording_date),
    payment_date = COALESCE(EXCLUDED.payment_date, fct_dividend_calendar.payment_date),
    payout_ratio_pct = COALESCE(EXCLUDED.payout_ratio_pct, fct_dividend_calendar.payout_ratio_pct),
    dividend_safety_tier = COALESCE(
        EXCLUDED.dividend_safety_tier,
        fct_dividend_calendar.dividend_safety_tier
    );
"""

SQL_UPSERT_MART_SCREENER_LATEST = """
INSERT INTO mart_screener_latest (
    ticker,
    as_of_date,
    close_price,
    daily_change_pct,
    volume,
    market_cap_idr,
    ttm_eps,
    per_ttm,
    pbv,
    roe_pct,
    der,
    rev_growth_yoy_pct,
    net_inc_growth_yoy_pct,
    dividend_yield_pct,
    altman_z_score,
    beneish_m_score,
    distress_prob,
    risk_tier,
    shap_top3_en,
    shap_top3_id,
    model_version,
    updated_at
)
VALUES (
    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, NOW()
)
ON CONFLICT (ticker) DO UPDATE SET
    as_of_date = EXCLUDED.as_of_date,
    close_price = EXCLUDED.close_price,
    daily_change_pct = EXCLUDED.daily_change_pct,
    volume = EXCLUDED.volume,
    market_cap_idr = EXCLUDED.market_cap_idr,
    ttm_eps = EXCLUDED.ttm_eps,
    per_ttm = EXCLUDED.per_ttm,
    pbv = EXCLUDED.pbv,
    roe_pct = EXCLUDED.roe_pct,
    der = EXCLUDED.der,
    rev_growth_yoy_pct = EXCLUDED.rev_growth_yoy_pct,
    net_inc_growth_yoy_pct = EXCLUDED.net_inc_growth_yoy_pct,
    dividend_yield_pct = EXCLUDED.dividend_yield_pct,
    altman_z_score = EXCLUDED.altman_z_score,
    beneish_m_score = EXCLUDED.beneish_m_score,
    distress_prob = CASE
        WHEN EXCLUDED.model_version = 'rule-baseline-v0'
             AND mart_screener_latest.model_version <> 'rule-baseline-v0'
        THEN mart_screener_latest.distress_prob
        ELSE EXCLUDED.distress_prob
    END,
    risk_tier = CASE
        WHEN EXCLUDED.model_version = 'rule-baseline-v0'
             AND mart_screener_latest.model_version <> 'rule-baseline-v0'
        THEN mart_screener_latest.risk_tier
        ELSE EXCLUDED.risk_tier
    END,
    shap_top3_en = CASE
        WHEN EXCLUDED.model_version = 'rule-baseline-v0'
             AND mart_screener_latest.model_version <> 'rule-baseline-v0'
        THEN mart_screener_latest.shap_top3_en
        ELSE EXCLUDED.shap_top3_en
    END,
    shap_top3_id = CASE
        WHEN EXCLUDED.model_version = 'rule-baseline-v0'
             AND mart_screener_latest.model_version <> 'rule-baseline-v0'
        THEN mart_screener_latest.shap_top3_id
        ELSE EXCLUDED.shap_top3_id
    END,
    model_version = CASE
        WHEN EXCLUDED.model_version = 'rule-baseline-v0'
             AND mart_screener_latest.model_version <> 'rule-baseline-v0'
        THEN mart_screener_latest.model_version
        ELSE EXCLUDED.model_version
    END,
    updated_at = NOW();
"""


def assert_local_postgres_url(postgres_url: str) -> None:
    """Abort immediately if ``--env local`` targets a non-localhost Postgres endpoint."""
    lowered = postgres_url.lower()
    if "localhost" not in lowered and "127.0.0.1" not in lowered:
        raise RuntimeError(
            "Refusing to run '--env local' because Postgres URL points to a non-local host: "
            f"{postgres_url}"
        )


def _is_missing(val: Any) -> bool:
    if val is None or val is pd.NA:
        return True
    if isinstance(val, float) and (math.isnan(val) or not math.isfinite(val)):
        return True
    try:
        if bool(pd.isna(val)):
            return True
    except (TypeError, ValueError):
        return False
    return False


def _clean_float(val: Any, ndigits: int | None = None) -> float | None:
    if _is_missing(val):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    return round(num, ndigits) if ndigits is not None else num


def _clean_int(val: Any) -> int | None:
    num = _clean_float(val)
    return round(num) if num is not None else None


def _clean_date(val: Any) -> date | None:
    if _is_missing(val):
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    if isinstance(val, pd.Timestamp):
        return val.date()
    raw = str(val).strip()
    if not raw:
        return None
    return date.fromisoformat(raw[:10])


def _parse_special_notations(val: Any) -> list[str]:
    if val is None:
        return []
    if isinstance(val, str):
        stripped = val.strip()
        if not stripped or stripped == "[]":
            return []
        try:
            parsed = json.loads(stripped)
            if isinstance(parsed, list):
                return [str(x).strip() for x in parsed if str(x).strip()]
        except json.JSONDecodeError:
            cleaned = stripped.strip("[]")
            return [part.strip(" '\"") for part in cleaned.split(",") if part.strip(" '\"")]
        return []
    if hasattr(val, "tolist"):
        val = val.tolist()
    if isinstance(val, (list, tuple)):
        return [str(x).strip() for x in val if x is not None and str(x).strip()]
    return []


def _normalize_json_array(val: Any) -> str:
    if _is_missing(val):
        return "[]"
    if isinstance(val, str):
        stripped = val.strip()
        if not stripped:
            return "[]"
        try:
            parsed = json.loads(stripped)
            return json.dumps(parsed)
        except json.JSONDecodeError:
            return "[]"
    if hasattr(val, "tolist"):
        val = val.tolist()
    if isinstance(val, (list, tuple, dict)):
        return json.dumps(val)
    return "[]"


def build_dim_tickers_params(
    tickers_df: pd.DataFrame,
    *,
    extra_tickers: Sequence[str] = (),
) -> list[tuple[Any, ...]]:
    """Convert Silver ``dim_tickers`` DataFrame into idempotent upsert parameter tuples."""
    by_ticker: dict[str, tuple[Any, ...]] = {}

    if not tickers_df.empty:
        for row in tickers_df.to_dict(orient="records"):
            tkr = normalize_idx_ticker(str(row.get("ticker", "")))
            if not tkr:
                continue
            company = str(row.get("company_name") or f"PT {tkr} Tbk").strip()
            sector_raw = row.get("sector")
            sector = None if _is_missing(sector_raw) else str(sector_raw).strip()[:100]
            sub_raw = row.get("sub_sector")
            sub_sector = None if _is_missing(sub_raw) else str(sub_raw).strip()[:100]
            board_raw = row.get("listing_board")
            board = "Main" if _is_missing(board_raw) else str(board_raw).strip()[:50]
            notations = _parse_special_notations(row.get("special_notations"))
            active_raw = row.get("is_active", True)
            is_active = True if _is_missing(active_raw) else bool(active_raw)
            by_ticker[tkr] = (
                tkr[:10],
                company,
                sector,
                sub_sector,
                board,
                notations,
                is_active,
            )

    for raw_tkr in extra_tickers:
        tkr = normalize_idx_ticker(raw_tkr)
        if tkr and tkr not in by_ticker:
            by_ticker[tkr] = (tkr[:10], f"PT {tkr} Tbk", None, None, "Main", [], True)

    return [by_ticker[k] for k in sorted(by_ticker)]


def build_quarterly_financials_params(fin_df: pd.DataFrame) -> list[tuple[Any, ...]]:
    """Convert Silver ``fct_quarterly_financials`` DataFrame into upsert tuples."""
    if fin_df.empty:
        return []

    by_key: dict[tuple[str, int, int], tuple[Any, ...]] = {}
    for row in fin_df.to_dict(orient="records"):
        tkr = normalize_idx_ticker(str(row.get("ticker", "")))
        fy = _clean_int(row.get("fiscal_year"))
        fq = _clean_int(row.get("fiscal_quarter"))
        if not tkr or fy is None or fq not in {1, 2, 3, 4}:
            continue
        by_key[(tkr, fy, fq)] = (
            tkr[:10],
            fy,
            fq,
            _clean_float(row.get("revenue_idr"), 2),
            _clean_float(row.get("net_income_idr"), 2),
            _clean_float(row.get("operating_cf_idr"), 2),
            _clean_float(row.get("total_assets_idr"), 2),
            _clean_float(row.get("total_liabilities_idr"), 2),
            _clean_float(row.get("total_equity_idr"), 2),
            _clean_float(row.get("short_term_debt_idr"), 2),
            _clean_float(row.get("cash_and_equivalents_idr"), 2),
            _clean_float(row.get("eps"), 4),
            _clean_date(row.get("filing_date")),
        )

    return [by_key[k] for k in sorted(by_key)]


def build_dividend_calendar_params(corp_df: pd.DataFrame) -> list[tuple[Any, ...]]:
    """Filter Silver ``fct_corporate_actions`` to cash dividends and build upsert tuples."""
    if corp_df.empty:
        return []

    by_key: dict[tuple[str, date, float], tuple[Any, ...]] = {}
    for row in corp_df.to_dict(orient="records"):
        tkr = normalize_idx_ticker(str(row.get("ticker", "")))
        action_raw = row.get("action_type")
        action_type = (
            "CASH_DIVIDEND" if _is_missing(action_raw) else str(action_raw).strip().upper()
        )
        if action_type != "CASH_DIVIDEND":
            continue

        dps = _clean_float(row.get("dividend_per_share"), 4)
        cum_dt = _clean_date(row.get("cum_date"))
        if not tkr or dps is None or dps <= 0.0 or cum_dt is None:
            continue

        curr_raw = row.get("currency")
        currency = "IDR" if _is_missing(curr_raw) else str(curr_raw).strip().upper()[:5]
        tier_raw = row.get("dividend_safety_tier")
        safety_tier = None if _is_missing(tier_raw) else str(tier_raw).strip()[:20]

        by_key[(tkr, cum_dt, dps)] = (
            tkr[:10],
            _clean_int(row.get("fiscal_year")),
            dps,
            currency,
            cum_dt,
            _clean_date(row.get("ex_date")),
            _clean_date(row.get("recording_date")),
            _clean_date(row.get("payment_date")),
            _clean_float(row.get("payout_ratio_pct"), 4),
            safety_tier,
        )

    return [by_key[k] for k in sorted(by_key)]


def build_screener_latest_params(screener_df: pd.DataFrame) -> list[tuple[Any, ...]]:
    """Convert Gold ``mart_screener_snapshot`` DataFrame into ``mart_screener_latest`` tuples."""
    if screener_df.empty:
        return []

    by_ticker: dict[str, tuple[Any, ...]] = {}
    for row in screener_df.to_dict(orient="records"):
        tkr = normalize_idx_ticker(str(row.get("ticker", "")))
        as_of_dt = _clean_date(row.get("as_of_date"))
        if not tkr or as_of_dt is None:
            continue

        tier_raw = row.get("risk_tier")
        risk_tier = "SAFE" if _is_missing(tier_raw) else str(tier_raw).strip()[:20]
        ver_raw = row.get("model_version")
        model_ver = (
            BASELINE_MODEL_VERSION
            if _is_missing(ver_raw) or not str(ver_raw).strip()
            else str(ver_raw).strip()[:50]
        )

        by_ticker[tkr] = (
            tkr[:10],
            as_of_dt,
            _clean_float(row.get("close_price"), 2),
            _clean_float(row.get("daily_change_pct"), 4),
            _clean_int(row.get("volume")),
            _clean_float(row.get("market_cap_idr"), 2),
            _clean_float(row.get("ttm_eps"), 4),
            _clean_float(row.get("per_ttm"), 4),
            _clean_float(row.get("pbv"), 4),
            _clean_float(row.get("roe_pct"), 4),
            _clean_float(row.get("der"), 4),
            _clean_float(row.get("rev_growth_yoy_pct"), 4),
            _clean_float(row.get("net_inc_growth_yoy_pct"), 4),
            _clean_float(row.get("dividend_yield_pct"), 4),
            _clean_float(row.get("altman_z_score"), 4),
            _clean_float(row.get("beneish_m_score"), 4),
            _clean_float(row.get("distress_prob"), 5),
            risk_tier,
            _normalize_json_array(row.get("shap_top3_en")),
            _normalize_json_array(row.get("shap_top3_id")),
            model_ver,
        )

    return [by_ticker[k] for k in sorted(by_ticker)]


class DuckDBCatalogSourceReader:
    """Reads materialized Silver & Gold tables directly from a local ``dbt-duckdb`` file."""

    def __init__(self, duckdb_path: Path) -> None:
        self._duckdb_path = duckdb_path

    def load_serving_bundle(self) -> LakehouseServingBundle:
        if not self._duckdb_path.exists():
            raise FileNotFoundError(f"DuckDB catalog file not found: {self._duckdb_path}")

        with duckdb.connect(str(self._duckdb_path), read_only=False) as con:
            dim_df = con.execute("SELECT * FROM dim_tickers ORDER BY ticker").df()
            fin_df = con.execute(
                "SELECT * FROM fct_quarterly_financials "
                "ORDER BY ticker, fiscal_year, fiscal_quarter"
            ).df()
            corp_df = con.execute(
                "SELECT * FROM fct_corporate_actions ORDER BY cum_date DESC, ticker ASC"
            ).df()
            scr_df = con.execute("SELECT * FROM mart_screener_snapshot ORDER BY ticker").df()

        return LakehouseServingBundle(
            dim_tickers=dim_df,
            fct_quarterly_financials=fin_df,
            fct_corporate_actions=corp_df,
            mart_screener_snapshot=scr_df,
        )


class S3ParquetSourceReader:
    """Reads Silver & Gold Parquet partitions directly from S3 / Backblaze B2 / R2 / MinIO."""

    def __init__(
        self,
        settings: R2StorageSettings | None = None,
        s3_client: S3ListGetProtocol | None = None,
    ) -> None:
        self._settings = settings or R2StorageSettings()
        self._s3_client = s3_client

    def _get_client(self) -> S3ListGetProtocol:
        if self._s3_client is None:
            boto_cfg = BotoConfig(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                retries={"max_attempts": 3, "mode": "standard"},
            )
            client: S3ListGetProtocol = boto3.client(
                "s3",
                endpoint_url=self._settings.r2_endpoint_url,
                aws_access_key_id=self._settings.r2_access_key_id,
                aws_secret_access_key=self._settings.r2_secret_access_key,
                region_name=self._settings.r2_region,
                config=boto_cfg,
            )
            self._s3_client = client
        return self._s3_client

    def _read_parquet_key(self, key: str) -> pd.DataFrame:
        obj = self._get_client().get_object(Bucket=self._settings.r2_bucket, Key=key)
        raw_bytes: bytes = obj["Body"].read()
        return pd.read_parquet(io.BytesIO(raw_bytes), engine="pyarrow")

    def _list_parquet_keys(self, prefix: str) -> list[str]:
        try:
            resp = self._get_client().list_objects_v2(
                Bucket=self._settings.r2_bucket,
                Prefix=prefix,
            )
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in {"NoSuchBucket", "NoSuchKey", "404"}:
                return []
            raise

        contents = resp.get("Contents", [])
        keys = [
            str(item["Key"])
            for item in contents
            if isinstance(item, dict) and str(item.get("Key", "")).endswith(".parquet")
        ]
        return sorted(keys)

    def _read_all_partitions(self, prefix: str, *, required: bool) -> pd.DataFrame:
        keys = self._list_parquet_keys(prefix)
        if not keys:
            if required:
                raise FileNotFoundError(
                    f"No Parquet files found at s3://{self._settings.r2_bucket}/{prefix}"
                )
            return pd.DataFrame()
        frames = [self._read_parquet_key(k) for k in keys]
        return pd.concat(frames, ignore_index=True)

    def load_serving_bundle(self) -> LakehouseServingBundle:
        dim_df = self._read_parquet_key("silver/dim_tickers/latest.parquet")
        fin_df = self._read_all_partitions("silver/fct_quarterly_financials/", required=True)
        corp_df = self._read_all_partitions("silver/fct_corporate_actions/", required=False)

        screener_keys = self._list_parquet_keys("gold/mart_screener_snapshot/")
        if not screener_keys:
            raise FileNotFoundError(
                f"No screener snapshot Parquet found at "
                f"s3://{self._settings.r2_bucket}/gold/mart_screener_snapshot/"
            )
        # Sorted lexicographically by `dt=YYYY-MM-DD/data.parquet` -> last key is latest snapshot.
        scr_df = self._read_parquet_key(screener_keys[-1])

        return LakehouseServingBundle(
            dim_tickers=dim_df,
            fct_quarterly_financials=fin_df,
            fct_corporate_actions=corp_df,
            mart_screener_snapshot=scr_df,
        )


class PostgresNeonBatchWriter:
    """Executes PgBouncer-safe transactional bulk upserts into Neon / local Postgres."""

    def __init__(self, postgres_url: str, *, chunk_size: int = 500) -> None:
        self._postgres_url = postgres_url
        self._chunk_size = max(1, chunk_size)

    def _execute_chunks(self, sql: str, rows: Sequence[tuple[Any, ...]]) -> int:
        if not rows:
            return 0
        # prepare_threshold=None ensures compatibility with Neon -pooler PgBouncer transaction mode.
        with psycopg.connect(self._postgres_url, prepare_threshold=None) as conn:
            with conn.cursor() as cur:
                for offset in range(0, len(rows), self._chunk_size):
                    batch = rows[offset : offset + self._chunk_size]
                    cur.executemany(sql, batch)
            conn.commit()
        return len(rows)

    def upsert_dim_tickers(self, rows: Sequence[tuple[Any, ...]]) -> int:
        return self._execute_chunks(SQL_UPSERT_DIM_TICKERS, rows)

    def upsert_quarterly_financials(self, rows: Sequence[tuple[Any, ...]]) -> int:
        if not rows:
            return 0
        with psycopg.connect(self._postgres_url, prepare_threshold=None) as conn:
            with conn.cursor() as cur:
                cur.execute(SQL_ENSURE_QUARTERLY_FINANCIALS_CASH_COL)
                for offset in range(0, len(rows), self._chunk_size):
                    cur.executemany(
                        SQL_UPSERT_QUARTERLY_FINANCIALS,
                        rows[offset : offset + self._chunk_size],
                    )
            conn.commit()
        return len(rows)

    def upsert_dividend_calendar(self, rows: Sequence[tuple[Any, ...]]) -> int:
        if not rows:
            return 0
        # Surgically remove legacy weekend-shifted cum_date duplicates for the exact same
        # (ticker, ex_date, dividend_per_share) before upserting corrected business-day rows.
        prune_params = [
            (r[0], r[5], r[2], r[4]) for r in rows if r[5] is not None and r[4] is not None
        ]
        with psycopg.connect(self._postgres_url, prepare_threshold=None) as conn:
            with conn.cursor() as cur:
                cur.execute(SQL_ENSURE_DIVIDEND_CUT_PROB_COL)
                if prune_params:
                    for offset in range(0, len(prune_params), self._chunk_size):
                        cur.executemany(
                            SQL_PRUNE_SHIFTED_DIVIDEND_CUM_DATE,
                            prune_params[offset : offset + self._chunk_size],
                        )
                for offset in range(0, len(rows), self._chunk_size):
                    cur.executemany(
                        SQL_UPSERT_DIVIDEND_CALENDAR,
                        rows[offset : offset + self._chunk_size],
                    )
            conn.commit()
        return len(rows)

    def upsert_screener_latest(self, rows: Sequence[tuple[Any, ...]]) -> int:
        return self._execute_chunks(SQL_UPSERT_MART_SCREENER_LATEST, rows)


class NeonSyncRunner:
    """Coordinates reading Silver/Gold Lakehouse outputs, upserting Neon, and logging runs."""

    def __init__(
        self,
        *,
        source_reader: LakehouseSourceReaderProtocol,
        batch_writer: NeonBatchWriterProtocol,
        run_store: PipelineRunStoreProtocol,
    ) -> None:
        self._source_reader = source_reader
        self._batch_writer = batch_writer
        self._run_store = run_store

    def sync_all(self) -> NeonSyncSummary:
        """Execute idempotent FK-ordered bulk upserts and record ``pipeline_runs`` telemetry."""
        run_id = self._run_store.start_run(PIPELINE_NAME_NEON_SYNC)
        try:
            bundle = self._source_reader.load_serving_bundle()

            fin_rows = build_quarterly_financials_params(bundle.fct_quarterly_financials)
            div_rows = build_dividend_calendar_params(bundle.fct_corporate_actions)
            scr_rows = build_screener_latest_params(bundle.mart_screener_snapshot)

            referenced_tickers: list[str] = [
                *[str(r[0]) for r in fin_rows],
                *[str(r[0]) for r in div_rows],
                *[str(r[0]) for r in scr_rows],
            ]
            ticker_rows = build_dim_tickers_params(
                bundle.dim_tickers,
                extra_tickers=referenced_tickers,
            )

            # Strictly respect FK order: dim_tickers must be upserted first.
            n_tickers = self._batch_writer.upsert_dim_tickers(ticker_rows)
            NEON_SYNC_ROWS_UPSERTED_TOTAL.labels(table="dim_tickers").inc(n_tickers)

            n_fin = self._batch_writer.upsert_quarterly_financials(fin_rows)
            NEON_SYNC_ROWS_UPSERTED_TOTAL.labels(table="fct_quarterly_financials").inc(n_fin)

            n_div = self._batch_writer.upsert_dividend_calendar(div_rows)
            NEON_SYNC_ROWS_UPSERTED_TOTAL.labels(table="fct_dividend_calendar").inc(n_div)

            n_scr = self._batch_writer.upsert_screener_latest(scr_rows)
            NEON_SYNC_ROWS_UPSERTED_TOTAL.labels(table="mart_screener_latest").inc(n_scr)

            as_of_dates = [r[1] for r in scr_rows if isinstance(r[1], date)]
            watermark = (
                max(as_of_dates).isoformat()
                if as_of_dates
                else datetime.now(tz=UTC).date().isoformat()
            )
            total_rows = n_tickers + n_fin + n_div + n_scr

            self._run_store.finish_run(
                run_id,
                status="SUCCESS",
                rows_processed=total_rows,
                rows_quarantined=0,
                watermark_value=watermark,
            )

            summary = NeonSyncSummary(
                run_id=run_id,
                status="SUCCESS",
                tickers_upserted=n_tickers,
                financials_upserted=n_fin,
                dividends_upserted=n_div,
                screener_upserted=n_scr,
                watermark_value=watermark,
            )
            logger.info(
                "neon_sync.completed",
                run_id=run_id,
                tickers_upserted=n_tickers,
                financials_upserted=n_fin,
                dividends_upserted=n_div,
                screener_upserted=n_scr,
                total_rows_upserted=total_rows,
                watermark_value=watermark,
            )
            return summary
        except Exception as exc:
            logger.error(
                "neon_sync.failed",
                run_id=run_id,
                error=str(exc),
            )
            self._run_store.finish_run(
                run_id,
                status="FAILED",
                rows_processed=0,
                rows_quarantined=0,
                watermark_value=None,
            )
            raise


def resolve_duckdb_catalog_path(
    settings: NeonSyncSettings,
    env_mode: Literal["local", "prod"],
) -> Path | None:
    """Locate the dbt DuckDB catalog file if present on local disk."""
    candidates: list[Path] = []
    if settings.dbt_duckdb_path.strip():
        raw_p = Path(settings.dbt_duckdb_path.strip())
        candidates.append(raw_p)
        if not raw_p.is_absolute():
            candidates.append(Path("pipelines/dbt") / raw_p)

    default_name = f"arthala_{env_mode}.duckdb"
    candidates.extend(
        [
            Path("pipelines/dbt") / default_name,
            Path(default_name),
        ]
    )
    for candidate in candidates:
        if candidate.exists():
            return candidate
    return None


def build_source_reader(
    settings: NeonSyncSettings,
    *,
    env_mode: Literal["local", "prod"],
    source_mode: Literal["auto", "duckdb", "s3"] = "auto",
) -> LakehouseSourceReaderProtocol:
    """Build either ``DuckDBCatalogSourceReader`` or ``S3ParquetSourceReader``."""
    if source_mode == "s3":
        return S3ParquetSourceReader(settings=settings.to_r2_storage_settings())

    duckdb_file = resolve_duckdb_catalog_path(settings, env_mode)
    if source_mode == "duckdb":
        resolved = duckdb_file or (Path("pipelines/dbt") / f"arthala_{env_mode}.duckdb")
        return DuckDBCatalogSourceReader(resolved)

    if duckdb_file is not None:
        logger.info("neon_sync.using_duckdb_source", path=str(duckdb_file))
        return DuckDBCatalogSourceReader(duckdb_file)

    logger.info(
        "neon_sync.using_s3_parquet_source",
        bucket=settings.r2_bucket,
        endpoint=settings.r2_endpoint_url,
    )
    return S3ParquetSourceReader(settings=settings.to_r2_storage_settings())


def load_neon_sync_settings(env_mode: Literal["local", "prod"]) -> NeonSyncSettings:
    """Load settings for ``local`` (``.env``) or ``prod`` (``.env.local`` + ``.env.prod``)."""
    if env_mode == "prod":
        overrides: dict[str, Any] = {}
        for candidate in (Path(".env.local"), Path(".env.prod")):
            if candidate.exists():
                for key, val in dotenv_values(candidate).items():
                    if val is not None and val != "":
                        overrides[key] = val
        if overrides:
            return NeonSyncSettings.model_validate(overrides)
    return NeonSyncSettings()


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for ``python -m pipelines.ingestion.sync_neon``."""
    parser = argparse.ArgumentParser(
        description="Sync Silver & Gold Lakehouse datasets into Neon / local Postgres."
    )
    parser.add_argument(
        "--env",
        choices=("local", "prod"),
        default="local",
        help="Target environment ('local' enforces localhost Postgres safety guardrails).",
    )
    parser.add_argument(
        "--source",
        choices=("auto", "duckdb", "s3"),
        default="auto",
        help="Source reader ('auto' prefers dbt DuckDB catalog when present, else S3 Parquet).",
    )
    args = parser.parse_args(argv)

    env_mode: Literal["local", "prod"] = args.env
    source_mode: Literal["auto", "duckdb", "s3"] = args.source

    settings = load_neon_sync_settings(env_mode)
    target_pg_url = settings.resolved_postgres_url()
    if env_mode == "local":
        assert_local_postgres_url(target_pg_url)

    reader = build_source_reader(settings, env_mode=env_mode, source_mode=source_mode)
    runner = NeonSyncRunner(
        source_reader=reader,
        batch_writer=PostgresNeonBatchWriter(target_pg_url),
        run_store=PostgresPipelineRunStore(target_pg_url),
    )
    runner.sync_all()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
