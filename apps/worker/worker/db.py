"""Async Neon Postgres repository (`psycopg_pool`) for ``arthala-worker``."""

from __future__ import annotations

from typing import Any, Protocol

import structlog
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from apps.worker.worker.config import WorkerSettings

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)


def normalize_ticker_symbol(raw: str) -> str:
    """Normalize IDX ticker codes (strips ``.JK`` suffix and whitespace, uppercases)."""
    cleaned = raw.strip().upper()
    if cleaned.endswith(".JK"):
        cleaned = cleaned[:-3]
    return cleaned


class WorkerRepositoryProtocol(Protocol):
    """Async data-access contract for Telegram bot commands & Kafka watchlist alert fan-out."""

    async def open(self) -> None: ...

    async def close(self) -> None: ...

    async def claim_telegram_link_token(
        self,
        *,
        token: str,
        telegram_chat_id: int,
        ttl_seconds: int,
    ) -> dict[str, Any] | None: ...

    async def get_user_by_chat_id(self, telegram_chat_id: int) -> dict[str, Any] | None: ...

    async def get_user_by_id(self, user_id: str) -> dict[str, Any] | None: ...

    async def get_user_watchlist(self, user_id: str) -> list[dict[str, Any]]: ...

    async def get_ticker_score(self, ticker: str) -> dict[str, Any] | None: ...

    async def get_watchers_for_ticker(self, ticker: str) -> list[dict[str, Any]]: ...

    async def get_system_status_summary(self) -> dict[str, Any]: ...


class PostgresWorkerRepository:
    """PgBouncer-safe async Neon repository for ``arthala-worker`` (small 1..3 pool)."""

    def __init__(self, settings: WorkerSettings) -> None:
        self._settings = settings
        self._pool: AsyncConnectionPool[Any] | None = None

    async def open(self) -> None:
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
            "worker.db_pool_opened",
            min_size=self._settings.db_pool_min_size,
            max_size=self._settings.db_pool_max_size,
        )
        await self._ensure_dividend_cut_prob_column()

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
            logger.info("worker.dividend_cut_prob_column_ensured")
        except Exception as exc:
            logger.warning("worker.dividend_cut_prob_column_check_failed", error=str(exc))

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None
            logger.info("worker.db_pool_closed")

    def _require_pool(self) -> AsyncConnectionPool[Any]:
        if self._pool is None:
            raise RuntimeError("Worker DB connection pool is not initialized")
        return self._pool

    async def claim_telegram_link_token(
        self,
        *,
        token: str,
        telegram_chat_id: int,
        ttl_seconds: int,
    ) -> dict[str, Any] | None:
        """Atomically claim a single-use, TTL-bounded ``telegram_link_token``.

        Validates and row-locks the matching unexpired token *before* unbinding
        ``telegram_chat_id`` from any previous account so an invalid or expired
        ``/start <token>`` can never accidentally unlink an existing user.
        """
        cleaned_token = token.strip()
        if not cleaned_token:
            return None

        pool = self._require_pool()
        find_sql = """
            SELECT id::text AS id
            FROM users
            WHERE telegram_link_token = %s
              AND updated_at >= NOW() - make_interval(secs => %s)
            FOR UPDATE;
        """
        unbind_sql = """
            UPDATE users
            SET telegram_chat_id = NULL,
                updated_at = NOW()
            WHERE telegram_chat_id = %s
              AND id <> %s::uuid;
        """
        claim_sql = """
            UPDATE users
            SET telegram_chat_id = %s,
                telegram_link_token = NULL,
                updated_at = NOW()
            WHERE id = %s::uuid
              AND telegram_link_token = %s
            RETURNING
                id::text AS id,
                email,
                full_name,
                preferred_lang,
                telegram_chat_id,
                plan_tier,
                pro_expires_at;
        """
        async with pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(find_sql, (cleaned_token, ttl_seconds))
                target = await cur.fetchone()
                if target is None:
                    await conn.rollback()
                    return None
                target_user_id = str(target["id"])
                await cur.execute(unbind_sql, (telegram_chat_id, target_user_id))
                await cur.execute(claim_sql, (telegram_chat_id, target_user_id, cleaned_token))
                row = await cur.fetchone()
            await conn.commit()
        return dict(row) if row is not None else None

    async def get_user_by_chat_id(self, telegram_chat_id: int) -> dict[str, Any] | None:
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
            WHERE telegram_chat_id = %s;
        """
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(sql, (telegram_chat_id,))
            row = await cur.fetchone()
            return dict(row) if row is not None else None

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
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(sql, (user_id,))
            row = await cur.fetchone()
            return dict(row) if row is not None else None

    async def get_user_watchlist(self, user_id: str) -> list[dict[str, Any]]:
        pool = self._require_pool()
        sql = """
            SELECT
                w.ticker,
                d.company_name,
                w.alert_on_disclosure,
                w.alert_on_anomaly,
                w.alert_on_dividend,
                w.alert_on_risk_shift,
                m.close_price,
                m.daily_change_pct,
                m.dividend_yield_pct,
                m.distress_prob,
                m.risk_tier,
                div.dividend_safety_tier,
                div.dividend_cut_prob
            FROM watchlists w
            INNER JOIN dim_tickers d ON d.ticker = w.ticker
            LEFT JOIN mart_screener_latest m ON m.ticker = w.ticker
            LEFT JOIN LATERAL (
                SELECT
                    dividend_safety_tier,
                    dividend_cut_prob
                FROM fct_dividend_calendar
                WHERE ticker = w.ticker
                ORDER BY cum_date DESC
                LIMIT 1
            ) div ON TRUE
            WHERE w.user_id = %s::uuid
            ORDER BY w.ticker ASC;
        """
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(sql, (user_id,))
            return [dict(r) for r in await cur.fetchall()]

    async def get_ticker_score(self, ticker: str) -> dict[str, Any] | None:
        pool = self._require_pool()
        sql = """
            SELECT
                d.ticker,
                d.company_name,
                d.sector,
                d.listing_board,
                COALESCE(d.special_notations, ARRAY[]::text[]) AS special_notations,
                m.as_of_date,
                m.close_price,
                m.daily_change_pct,
                m.per_ttm,
                m.pbv,
                m.roe_pct,
                m.dividend_yield_pct,
                m.altman_z_score,
                m.beneish_m_score,
                m.distress_prob,
                m.risk_tier,
                m.shap_top3_en,
                m.shap_top3_id,
                m.model_version,
                div.latest_dividend_per_share,
                div.latest_dividend_cum_date,
                div.latest_payout_ratio_pct,
                div.dividend_safety_tier,
                div.dividend_cut_prob
            FROM dim_tickers d
            LEFT JOIN mart_screener_latest m ON m.ticker = d.ticker
            LEFT JOIN LATERAL (
                SELECT
                    dividend_per_share AS latest_dividend_per_share,
                    cum_date AS latest_dividend_cum_date,
                    payout_ratio_pct AS latest_payout_ratio_pct,
                    dividend_safety_tier,
                    dividend_cut_prob
                FROM fct_dividend_calendar
                WHERE ticker = d.ticker
                ORDER BY cum_date DESC
                LIMIT 1
            ) div ON TRUE
            WHERE d.ticker = %s;
        """
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(sql, (ticker,))
            row = await cur.fetchone()
            return dict(row) if row is not None else None

    async def get_watchers_for_ticker(self, ticker: str) -> list[dict[str, Any]]:
        pool = self._require_pool()
        sql = """
            SELECT
                u.id::text AS user_id,
                u.email,
                u.preferred_lang,
                u.telegram_chat_id,
                u.plan_tier,
                u.pro_expires_at,
                w.ticker,
                w.alert_on_disclosure,
                w.alert_on_anomaly,
                w.alert_on_dividend,
                w.alert_on_risk_shift
            FROM watchlists w
            INNER JOIN users u ON u.id = w.user_id
            WHERE w.ticker = %s
              AND u.telegram_chat_id IS NOT NULL;
        """
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(sql, (ticker,))
            return [dict(r) for r in await cur.fetchall()]

    async def get_system_status_summary(self) -> dict[str, Any]:
        pool = self._require_pool()
        screener_sql = """
            SELECT
                COUNT(*) AS tickers_tracked,
                MAX(as_of_date) AS latest_as_of_date,
                MAX(model_version) AS active_model_version
            FROM mart_screener_latest;
        """
        drift_sql = """
            SELECT drift_detected, finished_at
            FROM pipeline_runs
            WHERE pipeline_name = 'ml_drift_monitor'
            ORDER BY started_at DESC
            LIMIT 1;
        """
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(screener_sql)
            s_row = await cur.fetchone()
            await cur.execute(drift_sql)
            d_row = await cur.fetchone()

        return {
            "tickers_tracked": int(s_row["tickers_tracked"]) if s_row else 0,
            "latest_as_of_date": s_row["latest_as_of_date"] if s_row else None,
            "active_model_version": (
                str(s_row["active_model_version"])
                if s_row and s_row.get("active_model_version")
                else "rule-baseline-v0"
            ),
            "drift_detected": bool(d_row["drift_detected"]) if d_row else False,
            "last_drift_check_at": d_row["finished_at"] if d_row else None,
        }
