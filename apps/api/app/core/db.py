"""Async Neon Postgres repository (`psycopg_pool`) and bounded-TTL S3 OHLCV reader."""

from __future__ import annotations

import asyncio
import io
import time
from datetime import date, datetime
from typing import Any, Literal, Protocol

import boto3
import pyarrow.parquet as pq
import structlog
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
from psycopg import errors as pg_errors
from psycopg import sql
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from apps.api.app.core.config import ApiSettings

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)


class EmailAlreadyExistsError(Exception):
    """Raised when attempting to register an email that already exists in ``users``."""


# Strict SQL ORDER BY allow-list to guarantee zero SQL injection across screener sorts.
SCREENER_SORT_COLUMNS: dict[str, str] = {
    "ticker": "m.ticker",
    "close_price": "m.close_price",
    "daily_change_pct": "m.daily_change_pct",
    "volume": "m.volume",
    "market_cap_idr": "m.market_cap_idr",
    "per_ttm": "m.per_ttm",
    "pbv": "m.pbv",
    "roe_pct": "m.roe_pct",
    "der": "m.der",
    "rev_growth_yoy_pct": "m.rev_growth_yoy_pct",
    "net_inc_growth_yoy_pct": "m.net_inc_growth_yoy_pct",
    "dividend_yield_pct": "m.dividend_yield_pct",
    "altman_z_score": "m.altman_z_score",
    "beneish_m_score": "m.beneish_m_score",
    "distress_prob": "m.distress_prob",
}


def normalize_ticker_symbol(raw: str) -> str:
    """Normalize an IDX ticker symbol (strips ``.JK`` suffix and whitespace, uppercases)."""
    cleaned = raw.strip().upper()
    if cleaned.endswith(".JK"):
        cleaned = cleaned[:-3]
    return cleaned


class ApiRepositoryProtocol(Protocol):
    """Async data-access contract implemented by Neon Postgres and offline test fakes."""

    async def open(self) -> None: ...

    async def close(self) -> None: ...

    async def ping(self) -> bool: ...

    async def query_screener(
        self,
        *,
        q: str | None = None,
        sector: str | None = None,
        risk_tier: Literal["SAFE", "WATCH", "HIGH_RISK"] | None = None,
        min_per: float | None = None,
        max_per: float | None = None,
        min_pbv: float | None = None,
        max_pbv: float | None = None,
        min_roe: float | None = None,
        max_der: float | None = None,
        min_dividend_yield: float | None = None,
        only_fca: bool | None = None,
        sort_by: str = "market_cap_idr",
        sort_dir: Literal["asc", "desc"] = "desc",
        page: int = 1,
        page_size: int = 25,
    ) -> tuple[list[dict[str, Any]], int, list[str]]: ...

    async def get_ticker_profile_and_latest(self, ticker: str) -> dict[str, Any] | None: ...

    async def get_quarterly_financials(
        self,
        ticker: str,
        *,
        limit: int = 12,
    ) -> list[dict[str, Any]]: ...

    async def get_online_inference_context(
        self,
        ticker: str,
        *,
        as_of_date: date | None = None,
    ) -> dict[str, Any]: ...

    async def get_ticker_dividends(
        self,
        ticker: str,
        *,
        limit: int = 12,
    ) -> list[dict[str, Any]]: ...

    async def get_price_series(
        self,
        ticker: str,
        *,
        days: int = 180,
    ) -> list[dict[str, Any]]: ...

    async def query_dividend_calendar(
        self,
        *,
        from_date: date | None = None,
        to_date: date | None = None,
        ticker: str | None = None,
        upcoming_only: bool = False,
        page: int = 1,
        page_size: int = 50,
    ) -> tuple[list[dict[str, Any]], int]: ...

    async def get_user_by_id(self, user_id: str) -> dict[str, Any] | None: ...

    async def get_user_by_email(self, email: str) -> dict[str, Any] | None: ...

    async def create_user(
        self,
        *,
        email: str,
        password_hash: str,
        full_name: str | None = None,
        preferred_lang: Literal["en", "id"] = "en",
    ) -> dict[str, Any]: ...

    async def get_watchlist(self, user_id: str) -> list[dict[str, Any]]: ...

    async def ticker_exists(self, ticker: str) -> bool: ...

    async def is_ticker_in_watchlist(self, user_id: str, ticker: str) -> bool: ...

    async def count_watchlist(self, user_id: str) -> int: ...

    async def upsert_watchlist_item(
        self,
        *,
        user_id: str,
        ticker: str,
        alert_on_disclosure: bool,
        alert_on_anomaly: bool,
        alert_on_dividend: bool,
        alert_on_risk_shift: bool,
    ) -> dict[str, Any]: ...

    async def delete_watchlist_item(self, *, user_id: str, ticker: str) -> bool: ...

    async def set_telegram_link_token(self, *, user_id: str, token: str) -> None: ...

    async def get_system_status_snapshot(self) -> dict[str, Any]: ...


class S3PriceSeriesReader:
    """Bounded-memory TTL-cached reader for Silver ``fct_daily_prices`` Parquet on R2/B2/MinIO."""

    def __init__(
        self,
        settings: ApiSettings,
        *,
        max_cache_entries: int = 64,
    ) -> None:
        self._settings = settings
        self._max_entries = max(1, max_cache_entries)
        self._ttl = settings.api_price_cache_ttl_seconds
        self._cache: dict[str, tuple[float, list[dict[str, Any]]]] = {}
        self._s3_client: Any = None

    def _get_s3_client(self) -> Any:
        if self._s3_client is None:
            cfg = BotoConfig(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                connect_timeout=3,
                read_timeout=6,
                retries={"max_attempts": 2, "mode": "standard"},
            )
            self._s3_client = boto3.client(
                "s3",
                endpoint_url=self._settings.r2_endpoint_url,
                aws_access_key_id=self._settings.r2_access_key_id,
                aws_secret_access_key=self._settings.r2_secret_access_key,
                region_name=self._settings.r2_region,
                config=cfg,
            )
        return self._s3_client

    def _read_sync(self, ticker: str, days: int) -> list[dict[str, Any]]:
        now = time.monotonic()
        cached = self._cache.get(ticker)
        if cached is not None and (now - cached[0]) < self._ttl:
            return cached[1][-days:]

        client = self._get_s3_client()
        try:
            resp = client.list_objects_v2(
                Bucket=self._settings.r2_bucket,
                Prefix="silver/fct_daily_prices/",
            )
        except Exception as exc:
            logger.debug("api.price_series_s3_unavailable", ticker=ticker, error=str(exc))
            return []

        keys = sorted(
            str(item["Key"])
            for item in resp.get("Contents", [])
            if isinstance(item, dict) and str(item.get("Key", "")).endswith(".parquet")
        )
        if not keys:
            return []

        # Read up to the 24 most recent monthly partitions to cap memory & latency.
        recent_keys = keys[-24:]
        columns = [
            "ticker",
            "trade_date",
            "open_price",
            "high_price",
            "low_price",
            "close_price",
            "volume",
            "daily_change_pct",
        ]
        rows: list[dict[str, Any]] = []
        for key in recent_keys:
            try:
                obj = client.get_object(Bucket=self._settings.r2_bucket, Key=key)
                buf = io.BytesIO(obj["Body"].read())
                table = pq.read_table(
                    buf,
                    columns=columns,
                    filters=[("ticker", "==", ticker)],
                )
            except (ClientError, Exception) as exc:
                logger.debug("api.price_partition_read_failed", key=key, error=str(exc))
                continue

            if table.num_rows == 0:
                continue
            for rec in table.to_pylist():
                td = rec.get("trade_date")
                if isinstance(td, datetime):
                    td = td.date()
                if not isinstance(td, date):
                    continue
                rows.append(
                    {
                        "trade_date": td,
                        "open": float(rec["open_price"])
                        if rec.get("open_price") is not None
                        else float(rec["close_price"]),
                        "high": float(rec["high_price"])
                        if rec.get("high_price") is not None
                        else float(rec["close_price"]),
                        "low": float(rec["low_price"])
                        if rec.get("low_price") is not None
                        else float(rec["close_price"]),
                        "close": float(rec["close_price"]),
                        "volume": int(rec["volume"] or 0),
                        "daily_change_pct": float(rec["daily_change_pct"])
                        if rec.get("daily_change_pct") is not None
                        else 0.0,
                    }
                )

        deduped: dict[date, dict[str, Any]] = {r["trade_date"]: r for r in rows}
        ordered = [deduped[d] for d in sorted(deduped)]

        if self._ttl > 0:
            if len(self._cache) >= self._max_entries:
                oldest_key = min(self._cache.items(), key=lambda item: item[1][0])[0]
                self._cache.pop(oldest_key, None)
            self._cache[ticker] = (now, ordered)

        return ordered[-days:]

    async def get_price_series(self, ticker: str, *, days: int = 180) -> list[dict[str, Any]]:
        """Offload S3 Parquet read to a worker thread so the async event loop never blocks."""
        return await asyncio.to_thread(self._read_sync, ticker, days)


class PostgresApiRepository:
    """PgBouncer-safe async Neon Postgres repository for all Arthala ID v1 REST routes."""

    def __init__(self, settings: ApiSettings) -> None:
        self._settings = settings
        self._pool: AsyncConnectionPool[Any] | None = None
        self._price_reader = S3PriceSeriesReader(settings)

    async def open(self) -> None:
        """Create and open the async connection pool with ``prepare_threshold=None``."""
        self._pool = AsyncConnectionPool(
            conninfo=self._settings.database_url,
            min_size=self._settings.db_pool_min_size,
            max_size=self._settings.db_pool_max_size,
            open=False,
            timeout=self._settings.db_connect_timeout_seconds,
            kwargs={
                "prepare_threshold": None,
                "row_factory": dict_row,
                "connect_timeout": max(2, int(self._settings.db_connect_timeout_seconds)),
            },
        )
        await self._pool.open(wait=False)
        logger.info(
            "api.db_pool_opened",
            min_size=self._settings.db_pool_min_size,
            max_size=self._settings.db_pool_max_size,
        )
        await self._ensure_users_password_hash_column()
        await self._ensure_quarterly_financials_cash_column()
        await self._ensure_dividend_cut_prob_column()

    async def _ensure_users_password_hash_column(self) -> None:
        """Idempotently ensure additive ``users.password_hash`` exists on older DBs."""
        if self._pool is None:
            return
        try:
            async with self._pool.connection() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        SELECT 1 AS ok
                        FROM information_schema.columns
                        WHERE table_schema = 'public'
                          AND table_name = 'users'
                          AND column_name = 'password_hash';
                        """
                    )
                    if await cur.fetchone() is not None:
                        return
                    await cur.execute(
                        """
                        SELECT 1 AS ok
                        FROM information_schema.tables
                        WHERE table_schema = 'public'
                          AND table_name = 'users';
                        """
                    )
                    if await cur.fetchone() is None:
                        return
                    await cur.execute(
                        "ALTER TABLE users ADD COLUMN IF NOT EXISTS password_hash TEXT;"
                    )
                await conn.commit()
            logger.info("api.users_password_hash_column_ensured")
        except Exception as exc:
            logger.warning("api.users_password_hash_column_check_failed", error=str(exc))

    async def _ensure_quarterly_financials_cash_column(self) -> None:
        """Idempotently ensure additive ``fct_quarterly_financials.cash_and_equivalents_idr``."""
        if self._pool is None:
            return
        try:
            async with self._pool.connection() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        SELECT 1 AS ok
                        FROM information_schema.columns
                        WHERE table_schema = 'public'
                          AND table_name = 'fct_quarterly_financials'
                          AND column_name = 'cash_and_equivalents_idr';
                        """
                    )
                    if await cur.fetchone() is not None:
                        return
                    await cur.execute(
                        """
                        SELECT 1 AS ok
                        FROM information_schema.tables
                        WHERE table_schema = 'public'
                          AND table_name = 'fct_quarterly_financials';
                        """
                    )
                    if await cur.fetchone() is None:
                        return
                    await cur.execute(
                        "ALTER TABLE fct_quarterly_financials "
                        "ADD COLUMN IF NOT EXISTS cash_and_equivalents_idr NUMERIC(20, 2);"
                    )
                await conn.commit()
            logger.info("api.quarterly_financials_cash_column_ensured")
        except Exception as exc:
            logger.warning("api.quarterly_financials_cash_column_check_failed", error=str(exc))

    async def _ensure_dividend_cut_prob_column(self) -> None:
        """Idempotently ensure additive ``fct_dividend_calendar.dividend_cut_prob``."""
        if self._pool is None:
            return
        try:
            async with self._pool.connection() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        SELECT 1 AS ok
                        FROM information_schema.columns
                        WHERE table_schema = 'public'
                          AND table_name = 'fct_dividend_calendar'
                          AND column_name = 'dividend_cut_prob';
                        """
                    )
                    if await cur.fetchone() is not None:
                        return
                    await cur.execute(
                        """
                        SELECT 1 AS ok
                        FROM information_schema.tables
                        WHERE table_schema = 'public'
                          AND table_name = 'fct_dividend_calendar';
                        """
                    )
                    if await cur.fetchone() is None:
                        return
                    await cur.execute(
                        "ALTER TABLE fct_dividend_calendar "
                        "ADD COLUMN IF NOT EXISTS dividend_cut_prob NUMERIC(6, 5);"
                    )
                await conn.commit()
            logger.info("api.dividend_cut_prob_column_ensured")
        except Exception as exc:
            logger.warning("api.dividend_cut_prob_column_check_failed", error=str(exc))

    async def close(self) -> None:
        """Close the async Postgres pool cleanly on shutdown."""
        if self._pool is not None:
            await self._pool.close()
            self._pool = None
            logger.info("api.db_pool_closed")

    def _require_pool(self) -> AsyncConnectionPool[Any]:
        if self._pool is None:
            raise RuntimeError("Database connection pool is not initialized")
        return self._pool

    async def ping(self) -> bool:
        try:
            pool = self._require_pool()
            async with pool.connection() as conn, conn.cursor() as cur:
                await cur.execute("SELECT 1 AS ok;")
                row = await cur.fetchone()
                return bool(row and row.get("ok") == 1)
        except Exception as exc:
            logger.warning("api.db_ping_failed", error=str(exc))
            return False

    async def query_screener(
        self,
        *,
        q: str | None = None,
        sector: str | None = None,
        risk_tier: Literal["SAFE", "WATCH", "HIGH_RISK"] | None = None,
        min_per: float | None = None,
        max_per: float | None = None,
        min_pbv: float | None = None,
        max_pbv: float | None = None,
        min_roe: float | None = None,
        max_der: float | None = None,
        min_dividend_yield: float | None = None,
        only_fca: bool | None = None,
        sort_by: str = "market_cap_idr",
        sort_dir: Literal["asc", "desc"] = "desc",
        page: int = 1,
        page_size: int = 25,
    ) -> tuple[list[dict[str, Any]], int, list[str]]:
        pool = self._require_pool()
        where_parts: list[sql.Composable] = [sql.SQL("d.is_active = TRUE")]
        params: list[Any] = []

        if q and q.strip():
            like_val = f"%{q.strip()}%"
            where_parts.append(sql.SQL("(m.ticker ILIKE %s OR d.company_name ILIKE %s)"))
            params.extend([like_val, like_val])
        if sector and sector.strip():
            where_parts.append(sql.SQL("d.sector = %s"))
            params.append(sector.strip())
        if risk_tier is not None:
            where_parts.append(sql.SQL("m.risk_tier = %s"))
            params.append(risk_tier)
        if min_per is not None:
            where_parts.append(sql.SQL("m.per_ttm >= %s"))
            params.append(min_per)
        if max_per is not None:
            where_parts.append(sql.SQL("m.per_ttm <= %s"))
            params.append(max_per)
        if min_pbv is not None:
            where_parts.append(sql.SQL("m.pbv >= %s"))
            params.append(min_pbv)
        if max_pbv is not None:
            where_parts.append(sql.SQL("m.pbv <= %s"))
            params.append(max_pbv)
        if min_roe is not None:
            where_parts.append(sql.SQL("m.roe_pct >= %s"))
            params.append(min_roe)
        if max_der is not None:
            where_parts.append(sql.SQL("m.der <= %s"))
            params.append(max_der)
        if min_dividend_yield is not None:
            where_parts.append(sql.SQL("m.dividend_yield_pct >= %s"))
            params.append(min_dividend_yield)
        if only_fca is True:
            where_parts.append(
                sql.SQL(
                    "(COALESCE(cardinality(d.special_notations), 0) > 0 "
                    "OR d.listing_board = 'Watchlist')"
                )
            )
        elif only_fca is False:
            where_parts.append(
                sql.SQL(
                    "(COALESCE(cardinality(d.special_notations), 0) = 0 "
                    "AND COALESCE(d.listing_board, '') <> 'Watchlist')"
                )
            )

        where_sql = sql.SQL(" AND ").join(where_parts)
        sort_col_name = SCREENER_SORT_COLUMNS.get(sort_by, "m.market_cap_idr")
        alias_part, col_part = sort_col_name.split(".", 1)
        sort_ident = sql.Identifier(alias_part, col_part)
        order_dir = sql.SQL("ASC") if sort_dir == "asc" else sql.SQL("DESC")
        offset = (page - 1) * page_size

        count_sql = sql.SQL(
            """
            SELECT COUNT(*) AS total
            FROM mart_screener_latest m
            INNER JOIN dim_tickers d ON d.ticker = m.ticker
            WHERE {where_clause};
            """
        ).format(where_clause=where_sql)
        data_sql = sql.SQL(
            """
            SELECT
                m.ticker,
                d.company_name,
                d.sector,
                d.sub_sector,
                d.listing_board,
                COALESCE(d.special_notations, ARRAY[]::text[]) AS special_notations,
                m.as_of_date,
                m.close_price,
                m.daily_change_pct,
                m.volume,
                m.market_cap_idr,
                m.ttm_eps,
                m.per_ttm,
                m.pbv,
                m.roe_pct,
                m.der,
                m.rev_growth_yoy_pct,
                m.net_inc_growth_yoy_pct,
                m.dividend_yield_pct,
                m.altman_z_score,
                m.beneish_m_score,
                m.distress_prob,
                m.risk_tier,
                m.model_version
            FROM mart_screener_latest m
            INNER JOIN dim_tickers d ON d.ticker = m.ticker
            WHERE {where_clause}
            ORDER BY {sort_col} {order_dir} NULLS LAST, m.ticker ASC
            LIMIT %s OFFSET %s;
            """
        ).format(where_clause=where_sql, sort_col=sort_ident, order_dir=order_dir)
        sectors_sql = """
            SELECT DISTINCT d.sector
            FROM dim_tickers d
            INNER JOIN mart_screener_latest m ON m.ticker = d.ticker
            WHERE d.is_active = TRUE AND d.sector IS NOT NULL
            ORDER BY d.sector ASC;
        """

        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(count_sql, tuple(params))
            count_row = await cur.fetchone()
            total = int(count_row["total"]) if count_row else 0

            await cur.execute(data_sql, (*params, page_size, offset))
            rows = [dict(r) for r in await cur.fetchall()]

            await cur.execute(sectors_sql)
            sectors = [str(r["sector"]) for r in await cur.fetchall() if r.get("sector")]

        return rows, total, sectors

    async def get_ticker_profile_and_latest(self, ticker: str) -> dict[str, Any] | None:
        pool = self._require_pool()
        sql = """
            SELECT
                d.ticker,
                d.company_name,
                d.sector,
                d.sub_sector,
                d.listing_board,
                COALESCE(d.special_notations, ARRAY[]::text[]) AS special_notations,
                d.is_active,
                m.as_of_date,
                m.close_price,
                m.daily_change_pct,
                m.volume,
                m.market_cap_idr,
                m.ttm_eps,
                m.per_ttm,
                m.pbv,
                m.roe_pct,
                m.der,
                m.rev_growth_yoy_pct,
                m.net_inc_growth_yoy_pct,
                m.dividend_yield_pct,
                m.altman_z_score,
                m.beneish_m_score,
                m.distress_prob,
                m.risk_tier,
                m.shap_top3_en,
                m.shap_top3_id,
                m.model_version,
                m.updated_at
            FROM dim_tickers d
            LEFT JOIN mart_screener_latest m ON m.ticker = d.ticker
            WHERE d.ticker = %s;
        """
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(sql, (ticker,))
            row = await cur.fetchone()
            return dict(row) if row is not None else None

    async def get_quarterly_financials(
        self,
        ticker: str,
        *,
        limit: int = 12,
    ) -> list[dict[str, Any]]:
        pool = self._require_pool()
        sql = """
            SELECT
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
            FROM fct_quarterly_financials
            WHERE ticker = %s
              AND (
                  filing_date IS NULL
                  OR filing_date >= (
                      make_date(fiscal_year, fiscal_quarter * 3, 1) + INTERVAL '1 month'
                  )::date
              )
            ORDER BY fiscal_year DESC, fiscal_quarter DESC
            LIMIT %s;
        """
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(sql, (ticker, limit))
            rows = [dict(r) for r in await cur.fetchall()]
        rows.reverse()
        return rows

    async def get_online_inference_context(
        self,
        ticker: str,
        *,
        as_of_date: date | None = None,
    ) -> dict[str, Any]:
        """Compute within-sector ``CUME_DIST`` percentiles & 3y dividend streak for online ML."""
        pool = self._require_pool()
        sector_sql = """
            WITH latest_fin AS (
                SELECT DISTINCT ON (ticker)
                    ticker,
                    fiscal_quarter,
                    net_income_idr,
                    operating_cf_idr,
                    total_assets_idr,
                    total_liabilities_idr
                FROM fct_quarterly_financials
                WHERE filing_date IS NULL
                   OR filing_date >= (
                       make_date(fiscal_year, fiscal_quarter * 3, 1) + INTERVAL '1 month'
                   )::date
                ORDER BY ticker, fiscal_year DESC, fiscal_quarter DESC
            ),
            peer_metrics AS (
                SELECT
                    m.ticker,
                    COALESCE(d.sector, 'Unclassified') AS sector,
                    m.altman_z_score::double precision AS altman_z_score,
                    m.roe_pct::double precision AS roe_pct,
                    m.beneish_m_score::double precision AS beneish_m_score,
                    CASE
                        WHEN f.total_assets_idr IS NOT NULL
                             AND f.total_assets_idr > 0
                             AND f.total_liabilities_idr IS NOT NULL
                        THEN (f.total_liabilities_idr / f.total_assets_idr)::double precision
                        ELSE NULL
                    END AS leverage_assets_ratio,
                    CASE
                        WHEN f.total_assets_idr IS NOT NULL
                             AND f.total_assets_idr > 0
                             AND f.net_income_idr IS NOT NULL
                             AND f.operating_cf_idr IS NOT NULL
                        THEN GREATEST(
                            -10.0,
                            LEAST(
                                10.0,
                                (
                                    (
                                        (f.net_income_idr - f.operating_cf_idr)
                                        * (4.0 / GREATEST(f.fiscal_quarter, 1))
                                    ) / f.total_assets_idr
                                )::double precision
                            )
                        )
                        ELSE NULL
                    END AS accruals_ratio
                FROM mart_screener_latest m
                INNER JOIN dim_tickers d ON d.ticker = m.ticker
                LEFT JOIN latest_fin f ON f.ticker = m.ticker
                WHERE d.is_active = TRUE
            ),
            target_sector AS (
                SELECT sector FROM peer_metrics WHERE ticker = %s LIMIT 1
            ),
            sector_peers AS (
                SELECT pm.*
                FROM peer_metrics pm
                INNER JOIN target_sector ts ON pm.sector = ts.sector
            )
            SELECT
                (
                    SELECT CASE
                        WHEN p.altman_z_score IS NULL THEN NULL
                        ELSE ROUND((
                            SELECT (
                                COUNT(*) FILTER (WHERE sp.altman_z_score <= p.altman_z_score)
                            )::numeric / NULLIF(
                                COUNT(*) FILTER (WHERE sp.altman_z_score IS NOT NULL), 0
                            )
                            FROM sector_peers sp
                        ) * 100.0, 2)
                    END
                    FROM sector_peers p WHERE p.ticker = %s
                ) AS altman_z_sector_pct,
                (
                    SELECT CASE
                        WHEN p.roe_pct IS NULL THEN NULL
                        ELSE ROUND((
                            SELECT (
                                COUNT(*) FILTER (WHERE sp.roe_pct <= p.roe_pct)
                            )::numeric / NULLIF(
                                COUNT(*) FILTER (WHERE sp.roe_pct IS NOT NULL), 0
                            )
                            FROM sector_peers sp
                        ) * 100.0, 2)
                    END
                    FROM sector_peers p WHERE p.ticker = %s
                ) AS roe_sector_pct,
                (
                    SELECT CASE
                        WHEN p.leverage_assets_ratio IS NULL THEN NULL
                        ELSE ROUND((
                            SELECT (
                                COUNT(*) FILTER (
                                    WHERE sp.leverage_assets_ratio <= p.leverage_assets_ratio
                                )
                            )::numeric / NULLIF(
                                COUNT(*) FILTER (WHERE sp.leverage_assets_ratio IS NOT NULL), 0
                            )
                            FROM sector_peers sp
                        ) * 100.0, 2)
                    END
                    FROM sector_peers p WHERE p.ticker = %s
                ) AS der_sector_pct,
                (
                    SELECT CASE
                        WHEN p.accruals_ratio IS NULL THEN NULL
                        ELSE ROUND((
                            SELECT (
                                COUNT(*) FILTER (WHERE sp.accruals_ratio <= p.accruals_ratio)
                            )::numeric / NULLIF(
                                COUNT(*) FILTER (WHERE sp.accruals_ratio IS NOT NULL), 0
                            )
                            FROM sector_peers sp
                        ) * 100.0, 2)
                    END
                    FROM sector_peers p WHERE p.ticker = %s
                ) AS accruals_sector_pct,
                (
                    SELECT CASE
                        WHEN p.beneish_m_score IS NULL THEN NULL
                        ELSE ROUND((
                            SELECT (
                                COUNT(*) FILTER (WHERE sp.beneish_m_score <= p.beneish_m_score)
                            )::numeric / NULLIF(
                                COUNT(*) FILTER (WHERE sp.beneish_m_score IS NOT NULL), 0
                            )
                            FROM sector_peers sp
                        ) * 100.0, 2)
                    END
                    FROM sector_peers p WHERE p.ticker = %s
                ) AS beneish_m_sector_pct;
        """
        streak_sql = """
            SELECT LEAST(3, COUNT(DISTINCT EXTRACT(YEAR FROM cum_date)::integer))
                AS dividend_streak_3y
            FROM fct_dividend_calendar
            WHERE ticker = %s
              AND COALESCE(dividend_per_share, 0.0) > 0.0
              AND cum_date > (COALESCE(%s::date, CURRENT_DATE) - INTERVAL '1096 days')
              AND cum_date <= COALESCE(%s::date, CURRENT_DATE);
        """
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(sector_sql, (ticker, ticker, ticker, ticker, ticker, ticker))
            pct_row = await cur.fetchone()
            await cur.execute(streak_sql, (ticker, as_of_date, as_of_date))
            streak_row = await cur.fetchone()

        def _opt_float(val: Any) -> float | None:
            return float(val) if val is not None else None

        return {
            "dividend_streak_3y": int(streak_row["dividend_streak_3y"])
            if streak_row and streak_row.get("dividend_streak_3y") is not None
            else 0,
            "altman_z_sector_pct": _opt_float(pct_row.get("altman_z_sector_pct"))
            if pct_row
            else None,
            "roe_sector_pct": _opt_float(pct_row.get("roe_sector_pct")) if pct_row else None,
            "der_sector_pct": _opt_float(pct_row.get("der_sector_pct")) if pct_row else None,
            "accruals_sector_pct": _opt_float(pct_row.get("accruals_sector_pct"))
            if pct_row
            else None,
            "beneish_m_sector_pct": _opt_float(pct_row.get("beneish_m_sector_pct"))
            if pct_row
            else None,
        }

    async def get_ticker_dividends(
        self,
        ticker: str,
        *,
        limit: int = 12,
    ) -> list[dict[str, Any]]:
        pool = self._require_pool()
        sql = """
            SELECT
                id,
                ticker,
                fiscal_year,
                dividend_per_share,
                currency,
                cum_date,
                ex_date,
                recording_date,
                payment_date,
                payout_ratio_pct,
                dividend_safety_tier,
                dividend_cut_prob
            FROM fct_dividend_calendar
            WHERE ticker = %s
            ORDER BY cum_date DESC
            LIMIT %s;
        """
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(sql, (ticker, limit))
            return [dict(r) for r in await cur.fetchall()]

    async def get_price_series(self, ticker: str, *, days: int = 180) -> list[dict[str, Any]]:
        return await self._price_reader.get_price_series(ticker, days=days)

    async def query_dividend_calendar(
        self,
        *,
        from_date: date | None = None,
        to_date: date | None = None,
        ticker: str | None = None,
        upcoming_only: bool = False,
        page: int = 1,
        page_size: int = 50,
    ) -> tuple[list[dict[str, Any]], int]:
        pool = self._require_pool()
        clauses: list[sql.Composable] = [sql.SQL("TRUE")]
        params: list[Any] = []

        if upcoming_only:
            clauses.append(sql.SQL("c.cum_date >= CURRENT_DATE"))
        if from_date is not None:
            clauses.append(sql.SQL("c.cum_date >= %s"))
            params.append(from_date)
        if to_date is not None:
            clauses.append(sql.SQL("c.cum_date <= %s"))
            params.append(to_date)
        if ticker and ticker.strip():
            clauses.append(sql.SQL("c.ticker = %s"))
            params.append(normalize_ticker_symbol(ticker))

        where_sql = sql.SQL(" AND ").join(clauses)
        offset = (page - 1) * page_size

        count_sql = sql.SQL(
            "SELECT COUNT(*) AS total FROM fct_dividend_calendar c WHERE {where_clause};"
        ).format(where_clause=where_sql)
        data_sql = sql.SQL(
            """
            SELECT
                c.id,
                c.ticker,
                d.company_name,
                d.sector,
                c.fiscal_year,
                c.dividend_per_share,
                c.currency,
                c.cum_date,
                c.ex_date,
                c.recording_date,
                c.payment_date,
                c.payout_ratio_pct,
                c.dividend_safety_tier,
                c.dividend_cut_prob,
                m.close_price,
                m.dividend_yield_pct,
                m.risk_tier
            FROM fct_dividend_calendar c
            INNER JOIN dim_tickers d ON d.ticker = c.ticker
            LEFT JOIN mart_screener_latest m ON m.ticker = c.ticker
            WHERE {where_clause}
            ORDER BY c.cum_date DESC, c.ticker ASC
            LIMIT %s OFFSET %s;
            """
        ).format(where_clause=where_sql)
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(count_sql, tuple(params))
            cnt = await cur.fetchone()
            total = int(cnt["total"]) if cnt else 0

            await cur.execute(data_sql, (*params, page_size, offset))
            rows = [dict(r) for r in await cur.fetchall()]
        return rows, total

    async def get_user_by_id(self, user_id: str) -> dict[str, Any] | None:
        pool = self._require_pool()
        sql = """
            SELECT
                id::text AS id,
                email,
                full_name,
                preferred_lang,
                telegram_chat_id,
                plan_tier,
                pro_expires_at
            FROM users
            WHERE id = %s::uuid;
        """
        try:
            async with pool.connection() as conn, conn.cursor() as cur:
                await cur.execute(sql, (user_id,))
                row = await cur.fetchone()
                return dict(row) if row is not None else None
        except Exception as exc:
            logger.debug("api.get_user_by_id_failed", user_id=user_id, error=str(exc))
            return None

    async def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        pool = self._require_pool()
        normalized = email.strip().lower()
        query = """
            SELECT
                id::text AS id,
                email,
                password_hash,
                full_name,
                preferred_lang,
                telegram_chat_id,
                plan_tier,
                pro_expires_at
            FROM users
            WHERE LOWER(email) = LOWER(%s)
            LIMIT 1;
        """
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(query, (normalized,))
            row = await cur.fetchone()
            return dict(row) if row is not None else None

    async def create_user(
        self,
        *,
        email: str,
        password_hash: str,
        full_name: str | None = None,
        preferred_lang: Literal["en", "id"] = "en",
    ) -> dict[str, Any]:
        pool = self._require_pool()
        normalized = email.strip().lower()
        clean_name = full_name.strip() if full_name and full_name.strip() else None
        insert_sql = """
            INSERT INTO users (
                email,
                password_hash,
                full_name,
                preferred_lang,
                plan_tier
            )
            VALUES (%s, %s, %s, %s, 'FREE')
            RETURNING
                id::text AS id,
                email,
                full_name,
                preferred_lang,
                telegram_chat_id,
                plan_tier,
                pro_expires_at;
        """
        try:
            async with pool.connection() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        insert_sql,
                        (normalized, password_hash, clean_name, preferred_lang),
                    )
                    row = await cur.fetchone()
                await conn.commit()
        except pg_errors.UniqueViolation as exc:
            raise EmailAlreadyExistsError(normalized) from exc

        if row is None:
            raise RuntimeError("Failed to create user account")
        return dict(row)

    async def get_watchlist(self, user_id: str) -> list[dict[str, Any]]:
        pool = self._require_pool()
        sql = """
            SELECT
                w.ticker,
                d.company_name,
                d.sector,
                w.alert_on_disclosure,
                w.alert_on_anomaly,
                w.alert_on_dividend,
                w.alert_on_risk_shift,
                w.created_at,
                m.as_of_date,
                m.close_price,
                m.daily_change_pct,
                m.dividend_yield_pct,
                m.distress_prob,
                m.risk_tier
            FROM watchlists w
            INNER JOIN dim_tickers d ON d.ticker = w.ticker
            LEFT JOIN mart_screener_latest m ON m.ticker = w.ticker
            WHERE w.user_id = %s::uuid
            ORDER BY w.created_at DESC, w.ticker ASC;
        """
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(sql, (user_id,))
            return [dict(r) for r in await cur.fetchall()]

    async def ticker_exists(self, ticker: str) -> bool:
        pool = self._require_pool()
        sql = "SELECT 1 AS ok FROM dim_tickers WHERE ticker = %s;"
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(sql, (ticker,))
            return (await cur.fetchone()) is not None

    async def is_ticker_in_watchlist(self, user_id: str, ticker: str) -> bool:
        pool = self._require_pool()
        sql = "SELECT 1 AS ok FROM watchlists WHERE user_id = %s::uuid AND ticker = %s;"
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(sql, (user_id, ticker))
            return (await cur.fetchone()) is not None

    async def count_watchlist(self, user_id: str) -> int:
        pool = self._require_pool()
        sql = "SELECT COUNT(*) AS cnt FROM watchlists WHERE user_id = %s::uuid;"
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(sql, (user_id,))
            row = await cur.fetchone()
            return int(row["cnt"]) if row else 0

    async def upsert_watchlist_item(
        self,
        *,
        user_id: str,
        ticker: str,
        alert_on_disclosure: bool,
        alert_on_anomaly: bool,
        alert_on_dividend: bool,
        alert_on_risk_shift: bool,
    ) -> dict[str, Any]:
        pool = self._require_pool()
        upsert_sql = """
            INSERT INTO watchlists (
                user_id,
                ticker,
                alert_on_disclosure,
                alert_on_anomaly,
                alert_on_dividend,
                alert_on_risk_shift
            )
            VALUES (%s::uuid, %s, %s, %s, %s, %s)
            ON CONFLICT (user_id, ticker) DO UPDATE SET
                alert_on_disclosure = EXCLUDED.alert_on_disclosure,
                alert_on_anomaly = EXCLUDED.alert_on_anomaly,
                alert_on_dividend = EXCLUDED.alert_on_dividend,
                alert_on_risk_shift = EXCLUDED.alert_on_risk_shift;
        """
        fetch_sql = """
            SELECT
                w.ticker,
                d.company_name,
                d.sector,
                w.alert_on_disclosure,
                w.alert_on_anomaly,
                w.alert_on_dividend,
                w.alert_on_risk_shift,
                w.created_at,
                m.as_of_date,
                m.close_price,
                m.daily_change_pct,
                m.dividend_yield_pct,
                m.distress_prob,
                m.risk_tier
            FROM watchlists w
            INNER JOIN dim_tickers d ON d.ticker = w.ticker
            LEFT JOIN mart_screener_latest m ON m.ticker = w.ticker
            WHERE w.user_id = %s::uuid AND w.ticker = %s;
        """
        async with pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    upsert_sql,
                    (
                        user_id,
                        ticker,
                        alert_on_disclosure,
                        alert_on_anomaly,
                        alert_on_dividend,
                        alert_on_risk_shift,
                    ),
                )
                await cur.execute(fetch_sql, (user_id, ticker))
                row = await cur.fetchone()
            await conn.commit()
        if row is None:
            raise RuntimeError(f"Failed to fetch upserted watchlist item for {ticker}")
        return dict(row)

    async def delete_watchlist_item(self, *, user_id: str, ticker: str) -> bool:
        pool = self._require_pool()
        sql = "DELETE FROM watchlists WHERE user_id = %s::uuid AND ticker = %s RETURNING ticker;"
        async with pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql, (user_id, ticker))
                deleted = (await cur.fetchone()) is not None
            await conn.commit()
        return deleted

    async def set_telegram_link_token(self, *, user_id: str, token: str) -> None:
        pool = self._require_pool()
        sql = """
            UPDATE users
            SET telegram_link_token = %s,
                updated_at = NOW()
            WHERE id = %s::uuid;
        """
        async with pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql, (token, user_id))
            await conn.commit()

    async def get_system_status_snapshot(self) -> dict[str, Any]:
        pool = self._require_pool()
        pipelines_sql = """
            SELECT DISTINCT ON (pipeline_name)
                run_id::text AS run_id,
                pipeline_name,
                status,
                rows_processed,
                rows_quarantined,
                watermark_value,
                drift_detected,
                started_at,
                finished_at
            FROM pipeline_runs
            ORDER BY pipeline_name, started_at DESC;
        """
        quarantine_sql = """
            SELECT COALESCE(SUM(rows_quarantined), 0) AS total_quarantined
            FROM pipeline_runs
            WHERE started_at >= NOW() - INTERVAL '30 days'
              AND pipeline_name <> 'ml_drift_monitor';
        """
        screener_sql = """
            SELECT
                COUNT(*) AS tickers_tracked,
                MAX(as_of_date) AS latest_as_of_date,
                MAX(model_version) AS latest_model_version
            FROM mart_screener_latest;
        """
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(pipelines_sql)
            pipelines = [dict(r) for r in await cur.fetchall()]

            await cur.execute(quarantine_sql)
            q_row = await cur.fetchone()
            total_quarantined = int(q_row["total_quarantined"]) if q_row else 0

            await cur.execute(screener_sql)
            s_row = await cur.fetchone()

        return {
            "pipelines": pipelines,
            "total_rows_quarantined_recent": total_quarantined,
            "tickers_tracked": int(s_row["tickers_tracked"]) if s_row else 0,
            "latest_screener_as_of": s_row["latest_as_of_date"] if s_row else None,
            "screener_model_version": s_row["latest_model_version"] if s_row else None,
        }
