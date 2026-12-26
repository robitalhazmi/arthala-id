"""EOD OHLCV and dividend/split collector for IDX (.JK) tickers via yfinance.

Implements Task 1.2a (``docs/Task.md``):
- Normalizes 4-letter IDX symbols (``BBCA`` <-> ``BBCA.JK``).
- Batches ticker downloads to avoid rate-limit spikes and oversized requests.
- Retries transient ``yfinance`` / network failures with exponential jittered backoff.
- Emits DataFrames shaped for ``PriceSchema`` and ``CorporateActionSchema``.
"""

from __future__ import annotations

import functools
import hashlib
import math
import secrets
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, Protocol

import pandas as pd
import structlog

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

DEFAULT_IDX_TICKERS: tuple[str, ...] = (
    "BBCA",
    "BBRI",
    "BMRI",
    "BBNI",
    "ASII",
    "TLKM",
    "UNVR",
    "WSKT",
)


def normalize_idx_ticker(raw_symbol: str) -> str:
    """Normalize ``'bbca.jk'`` or ``' BBCA '`` into canonical 4-letter ``'BBCA'``."""
    cleaned = raw_symbol.strip().upper()
    if cleaned.endswith(".JK"):
        cleaned = cleaned[:-3]
    return cleaned


def to_yahoo_symbol(idx_ticker: str) -> str:
    """Convert canonical ``'BBCA'`` into Yahoo Finance ``'BBCA.JK'``."""
    return f"{normalize_idx_ticker(idx_ticker)}.JK"


def chunk_tickers(tickers: Sequence[str], batch_size: int) -> list[list[str]]:
    """Split normalized unique tickers into fixed-size batches."""
    if batch_size < 1:
        raise ValueError("batch_size must be >= 1")
    seen: set[str] = set()
    ordered: list[str] = []
    for t in tickers:
        norm = normalize_idx_ticker(t)
        if norm and norm not in seen:
            seen.add(norm)
            ordered.append(norm)
    return [ordered[i : i + batch_size] for i in range(0, len(ordered), batch_size)]


@dataclass(frozen=True, slots=True)
class RawYFinanceFinancials:
    """Raw quarterly & annual financial statement frames returned by ``yfinance.Ticker``."""

    quarterly_income: pd.DataFrame
    quarterly_balance: pd.DataFrame
    quarterly_cashflow: pd.DataFrame
    annual_income: pd.DataFrame
    annual_balance: pd.DataFrame
    annual_cashflow: pd.DataFrame
    info: dict[str, Any]


class MarketDataProviderProtocol(Protocol):
    """Injectable market data provider interface for ``yfinance`` and offline tests."""

    def fetch_ohlcv_batch(
        self,
        yahoo_symbols: Sequence[str],
        *,
        start_date: date,
        end_date: date,
    ) -> pd.DataFrame: ...

    def fetch_ticker_actions(
        self,
        yahoo_symbol: str,
        *,
        start_date: date,
    ) -> tuple[pd.Series[float], pd.Series[float]]: ...


class YFinanceMarketProvider:
    """Production ``yfinance`` adapter for ``.JK`` OHLCV and corporate actions."""

    def fetch_ohlcv_batch(
        self,
        yahoo_symbols: Sequence[str],
        *,
        start_date: date,
        end_date: date,
    ) -> pd.DataFrame:
        import yfinance as yf

        # yfinance end date is exclusive, so add +1 day to include end_date EOD bar
        inclusive_end = (end_date + timedelta(days=1)).isoformat()
        raw = yf.download(
            tickers=list(yahoo_symbols),
            start=start_date.isoformat(),
            end=inclusive_end,
            group_by="ticker",
            auto_adjust=False,
            progress=False,
            threads=False,
        )
        return raw if isinstance(raw, pd.DataFrame) else pd.DataFrame()

    def fetch_ticker_actions(
        self,
        yahoo_symbol: str,
        *,
        start_date: date,
    ) -> tuple[pd.Series[float], pd.Series[float]]:
        import yfinance as yf

        ticker_obj = yf.Ticker(yahoo_symbol)
        dividends = ticker_obj.dividends
        splits = ticker_obj.splits

        start_ts = pd.Timestamp(start_date.isoformat())
        if isinstance(dividends, pd.Series) and not dividends.empty:
            div_idx = pd.to_datetime(dividends.index).tz_localize(None)
            dividends = pd.Series(dividends.to_numpy(dtype=float), index=div_idx)
            dividends = dividends[dividends.index >= start_ts]
        else:
            dividends = pd.Series(dtype=float)

        if isinstance(splits, pd.Series) and not splits.empty:
            split_idx = pd.to_datetime(splits.index).tz_localize(None)
            splits = pd.Series(splits.to_numpy(dtype=float), index=split_idx)
            splits = splits[splits.index >= start_ts]
        else:
            splits = pd.Series(dtype=float)

        return dividends, splits

    def fetch_ticker_financials(self, yahoo_symbol: str) -> RawYFinanceFinancials:
        """Fetch live quarterly & annual financial statements + share count from Yahoo Finance."""
        import yfinance as yf

        ticker_obj = yf.Ticker(yahoo_symbol)

        errors: list[Exception] = []

        def _safe_frame(attr: str, *, track_error: bool = False) -> pd.DataFrame:
            try:
                value = getattr(ticker_obj, attr)
                return value if isinstance(value, pd.DataFrame) else pd.DataFrame()
            except Exception as exc:
                if track_error:
                    errors.append(exc)
                return pd.DataFrame()

        try:
            raw_info = ticker_obj.info
            info = dict(raw_info) if isinstance(raw_info, dict) else {}
        except Exception:
            info = {}

        q_inc = _safe_frame("quarterly_income_stmt", track_error=True)
        q_bal = _safe_frame("quarterly_balance_sheet", track_error=True)
        q_cf = _safe_frame("quarterly_cashflow")
        a_inc = _safe_frame("income_stmt", track_error=True)
        a_bal = _safe_frame("balance_sheet", track_error=True)
        a_cf = _safe_frame("cashflow")

        no_quarterly = q_inc.empty or q_bal.empty
        no_annual = a_inc.empty or a_bal.empty
        if no_quarterly and no_annual and errors:
            raise errors[0]

        return RawYFinanceFinancials(
            quarterly_income=q_inc,
            quarterly_balance=q_bal,
            quarterly_cashflow=q_cf,
            annual_income=a_inc,
            annual_balance=a_bal,
            annual_cashflow=a_cf,
            info=info,
        )


def _jitter_fraction() -> float:
    """Cryptographically safe jitter fraction in [0.0, 0.5) (avoids S311 bandit warning)."""
    return (secrets.randbelow(500)) / 1000.0


class _EmptyFinancialsError(RuntimeError):
    """Internal retryable signal when Yahoo Finance transiently returns empty statements."""


def _previous_business_day(dt: date) -> date:
    """Return the latest weekday (Mon-Fri) strictly before ``dt`` (IDX T-1 cum-date)."""
    candidate = dt - timedelta(days=1)
    while candidate.weekday() >= 5:
        candidate -= timedelta(days=1)
    return candidate


def _next_business_day(dt: date) -> date:
    """Return the earliest weekday (Mon-Fri) strictly after ``dt`` (IDX T+1 recording date)."""
    candidate = dt + timedelta(days=1)
    while candidate.weekday() >= 5:
        candidate += timedelta(days=1)
    return candidate


def _next_or_same_business_day(dt: date) -> date:
    """Return ``dt`` when Mon-Fri, otherwise the following Monday (bank payment date)."""
    candidate = dt
    while candidate.weekday() >= 5:
        candidate += timedelta(days=1)
    return candidate


def infer_idx_dividend_fiscal_year(
    ex_dt: date,
    *,
    ticker_ex_dates: Sequence[date] = (),
) -> int:
    """Infer IDX fiscal year (*Tahun Buku*) for a cash dividend from its ex-dividend date.

    Follows Indonesian OJK/IDX RUPST & interim conventions (POJK 15/2020):
    - Jan-May ex-dates belong to prior fiscal year ``Y - 1`` (either late-Dec interims
      settling in Jan/Feb such as BMRI Jan 2026 -> FY2025, or RUPST finals in Mar-May
      such as BBCA Rp281 Mar 2026 -> FY2025, BBRI Apr -> FY2025, ASII/BMRI May -> FY2025).
    - June through July 10 ex-dates belong to ``Y - 1`` (late-June RUPST finals such as
      TLKM/UNVR) UNLESS the issuer already paid a Mar-May final dividend in calendar year
      ``Y`` (e.g., BBCA Jun 2026 Rp20 after Mar 2026 Rp281 -> FY2026 Q1 interim).
    - Mid-July through December ex-dates belong to current fiscal year ``Y`` (interims).
    """
    yr = ex_dt.year
    if ex_dt.month <= 5:
        return yr - 1
    if ex_dt.month == 6 or (ex_dt.month == 7 and ex_dt.day <= 10):
        has_earlier_final = any(
            d.year == yr and 3 <= d.month <= 5 and d < ex_dt for d in ticker_ex_dates
        )
        return yr if has_earlier_final else yr - 1
    return yr


class MarketCollector:
    """Batched EOD OHLCV & corporate actions collector with jittered retry backoff."""

    def __init__(
        self,
        provider: MarketDataProviderProtocol | None = None,
        *,
        batch_size: int = 20,
        max_retries: int = 3,
        base_backoff_seconds: float = 1.0,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self._provider = provider or YFinanceMarketProvider()
        self._batch_size = batch_size
        self._max_retries = max_retries
        self._base_backoff_seconds = base_backoff_seconds
        self._sleep_fn = sleep_fn

    def _call_with_backoff(self, operation_name: str, fn: Callable[[], Any]) -> Any:
        last_exc: Exception | None = None
        for attempt in range(self._max_retries):
            try:
                return fn()
            except Exception as exc:
                last_exc = exc
                if attempt + 1 >= self._max_retries:
                    break
                delay = self._base_backoff_seconds * (2**attempt) + _jitter_fraction()
                logger.warning(
                    "market_collector.retry_backoff",
                    operation=operation_name,
                    attempt=attempt + 1,
                    max_retries=self._max_retries,
                    backoff_seconds=round(delay, 3),
                    error=str(exc),
                )
                self._sleep_fn(delay)

        if last_exc is not None:
            raise last_exc
        raise RuntimeError(f"Operation {operation_name} failed without exception")

    def collect_ohlcv(
        self,
        tickers: Sequence[str],
        *,
        start_date: date,
        end_date: date | None = None,
    ) -> pd.DataFrame:
        """Fetch daily OHLCV rows across batched ``.JK`` tickers."""
        resolved_end = end_date or datetime.now(tz=UTC).date()
        batches = chunk_tickers(tickers, self._batch_size)
        records: list[dict[str, Any]] = []

        for batch in batches:
            yahoo_batch = [to_yahoo_symbol(t) for t in batch]
            raw_df: pd.DataFrame = self._call_with_backoff(
                f"fetch_ohlcv_batch({','.join(batch)})",
                functools.partial(
                    self._provider.fetch_ohlcv_batch,
                    yahoo_batch,
                    start_date=start_date,
                    end_date=resolved_end,
                ),
            )
            if raw_df.empty:
                continue
            records.extend(_normalize_yfinance_ohlcv_frame(raw_df, batch))

        columns = [
            "ticker",
            "trade_date",
            "open_price",
            "high_price",
            "low_price",
            "close_price",
            "volume",
            "adj_close",
            "source",
        ]
        if not records:
            return pd.DataFrame(columns=columns)
        return pd.DataFrame(records, columns=columns)

    def collect_dividends_and_splits(
        self,
        tickers: Sequence[str],
        *,
        start_date: date,
    ) -> pd.DataFrame:
        """Fetch cash dividends and stock splits for ``.JK`` tickers."""
        records: list[dict[str, Any]] = []
        for batch in chunk_tickers(tickers, self._batch_size):
            for ticker in batch:
                yahoo_sym = to_yahoo_symbol(ticker)
                dividends, splits = self._call_with_backoff(
                    f"fetch_ticker_actions({ticker})",
                    functools.partial(
                        self._provider.fetch_ticker_actions,
                        yahoo_sym,
                        start_date=start_date,
                    ),
                )
                ticker_ex_dates = [pd.Timestamp(str(ts)).date() for ts in dividends.index]
                for ts, amount in dividends.items():
                    ex_dt = pd.Timestamp(str(ts)).date()
                    # On IDX, cum_date is T-1 trading day (weekday) before ex_date,
                    # recording_date is T+1 business day, and payment is ~18 calendar days out.
                    cum_dt = _previous_business_day(ex_dt)
                    rec_dt = _next_business_day(ex_dt)
                    pay_dt = _next_or_same_business_day(ex_dt + timedelta(days=18))
                    inferred_fy = infer_idx_dividend_fiscal_year(
                        ex_dt,
                        ticker_ex_dates=ticker_ex_dates,
                    )
                    records.append(
                        {
                            "ticker": ticker,
                            "action_type": "CASH_DIVIDEND",
                            "fiscal_year": float(inferred_fy),
                            "dividend_per_share": float(amount),
                            "split_ratio": None,
                            "currency": "IDR",
                            "cum_date": cum_dt.isoformat(),
                            "ex_date": ex_dt.isoformat(),
                            "recording_date": rec_dt.isoformat(),
                            "payment_date": pay_dt.isoformat(),
                            "payout_ratio_pct": None,
                        }
                    )
                for ts, ratio in splits.items():
                    if float(ratio) <= 0:
                        continue
                    ex_dt = pd.Timestamp(str(ts)).date()
                    act_type = "STOCK_SPLIT" if float(ratio) >= 1.0 else "REVERSE_SPLIT"
                    records.append(
                        {
                            "ticker": ticker,
                            "action_type": act_type,
                            "fiscal_year": float(ex_dt.year),
                            "dividend_per_share": None,
                            "split_ratio": float(ratio),
                            "currency": "IDR",
                            "cum_date": ex_dt.isoformat(),
                            "ex_date": ex_dt.isoformat(),
                            "recording_date": None,
                            "payment_date": None,
                            "payout_ratio_pct": None,
                        }
                    )

        columns = [
            "ticker",
            "action_type",
            "fiscal_year",
            "dividend_per_share",
            "split_ratio",
            "currency",
            "cum_date",
            "ex_date",
            "recording_date",
            "payment_date",
            "payout_ratio_pct",
        ]
        if not records:
            return pd.DataFrame(columns=columns)
        return pd.DataFrame(records, columns=columns)

    def collect_financials_fallback(
        self,
        tickers: Sequence[str],
        *,
        as_of_date: date | None = None,
    ) -> pd.DataFrame:
        """Collect multi-quarter & annual financials from ``yfinance`` when IDX blocks requests."""
        fetch_fn = getattr(self._provider, "fetch_ticker_financials", None)
        columns = [
            "ticker",
            "fiscal_year",
            "fiscal_quarter",
            "filing_date",
            "revenue_idr",
            "net_income_idr",
            "operating_cf_idr",
            "total_assets_idr",
            "total_liabilities_idr",
            "total_equity_idr",
            "short_term_debt_idr",
            "cash_and_equivalents_idr",
            "retained_earnings_idr",
            "ebit_idr",
            "working_capital_idr",
            "eps",
            "currency",
            "filing_hash",
        ]
        if not callable(fetch_fn):
            return pd.DataFrame(columns=columns)

        resolved_date = as_of_date or datetime.now(tz=UTC).date()
        records: list[dict[str, Any]] = []
        ticker_idx = 0
        for batch in chunk_tickers(tickers, self._batch_size):
            for ticker in batch:
                if ticker_idx > 0:
                    self._sleep_fn(0.35 + _jitter_fraction() * 0.35)
                ticker_idx += 1
                yahoo_sym = to_yahoo_symbol(ticker)

                def _fetch_and_normalize(
                    sym: str = yahoo_sym,
                    tkr: str = ticker,
                ) -> list[dict[str, Any]]:
                    raw_fin: RawYFinanceFinancials = fetch_fn(sym)
                    normalized = normalize_yfinance_financials(
                        tkr, raw_fin, as_of_date=resolved_date
                    )
                    if not normalized:
                        raise _EmptyFinancialsError(
                            f"Empty Yahoo Finance financial statements for {tkr}"
                        )
                    return normalized

                try:
                    ticker_rows: list[dict[str, Any]] = self._call_with_backoff(
                        f"fetch_ticker_financials({ticker})",
                        _fetch_and_normalize,
                    )
                except _EmptyFinancialsError:
                    logger.warning(
                        "market_collector.financials_ticker_empty",
                        ticker=ticker,
                    )
                    continue
                except Exception as exc:
                    logger.warning(
                        "market_collector.financials_ticker_failed",
                        ticker=ticker,
                        error=str(exc),
                    )
                    continue
                records.extend(ticker_rows)

        if not records:
            return pd.DataFrame(columns=columns)
        return pd.DataFrame(records, columns=columns)


def _lookup_statement_value(
    df: pd.DataFrame,
    period_col: Any,
    row_candidates: Sequence[str],
) -> float | None:
    """Return the first finite float matching ``row_candidates`` (case-insensitive) at period."""
    if df.empty or period_col not in df.columns:
        return None
    index_map: dict[str, Any] = {str(idx).strip().lower(): idx for idx in df.index}
    for name in row_candidates:
        actual_idx = index_map.get(name.strip().lower())
        if actual_idx is None:
            continue
        raw_val: Any = df.at[actual_idx, period_col]
        if pd.isna(raw_val):
            continue
        try:
            num = float(raw_val)
        except (TypeError, ValueError):
            continue
        if math.isfinite(num):
            return num
    return None


def _extract_period_snapshot(
    *,
    income_df: pd.DataFrame,
    balance_df: pd.DataFrame,
    cashflow_df: pd.DataFrame,
    period_col: Any,
    shares_fallback: float | None,
) -> dict[str, float | None] | None:
    """Extract normalized income, balance-sheet, and cash-flow fields for a single period."""
    total_assets = _lookup_statement_value(balance_df, period_col, ("Total Assets",))
    if total_assets is None or total_assets <= 0.0:
        return None

    revenue = _lookup_statement_value(
        income_df,
        period_col,
        ("Total Revenue", "Operating Revenue", "Net Interest Income"),
    )
    net_income = _lookup_statement_value(
        income_df,
        period_col,
        (
            "Net Income Common Stockholders",
            "Net Income",
            "Net Income Continuous Operations",
            "Net Income Including Noncontrolling Interests",
        ),
    )
    total_equity = _lookup_statement_value(
        balance_df,
        period_col,
        (
            "Stockholders Equity",
            "Total Equity Gross Minority Interest",
            "Common Stock Equity",
        ),
    )
    if revenue is None or net_income is None or total_equity is None:
        return None

    total_liab = _lookup_statement_value(
        balance_df,
        period_col,
        ("Total Liabilities Net Minority Interest", "Total Liab"),
    )
    if total_liab is None:
        total_liab = max(0.0, total_assets - total_equity)

    operating_cf = _lookup_statement_value(
        cashflow_df,
        period_col,
        (
            "Operating Cash Flow",
            "Cash Flow From Continuing Operating Activities",
            "Cash Flowsfromusedin Operating Activities Direct",
            "Total Cash From Operating Activities",
        ),
    )
    if operating_cf is None:
        operating_cf = net_income

    short_term_debt = (
        _lookup_statement_value(
            balance_df,
            period_col,
            (
                "Current Debt",
                "Current Debt And Capital Lease Obligation",
                "Short Term Debt",
                "Commercial Paper",
            ),
        )
        or 0.0
    )
    cash_equiv = (
        _lookup_statement_value(
            balance_df,
            period_col,
            (
                "Cash And Cash Equivalents",
                "Cash Cash Equivalents And Short Term Investments",
                "Cash Financial",
            ),
        )
        or 0.0
    )
    retained_earnings = (
        _lookup_statement_value(balance_df, period_col, ("Retained Earnings",)) or 0.0
    )
    ebit = _lookup_statement_value(
        income_df,
        period_col,
        ("EBIT", "Operating Income", "Pretax Income"),
    )
    if ebit is None:
        ebit = net_income

    working_capital = _lookup_statement_value(balance_df, period_col, ("Working Capital",))
    if working_capital is None:
        curr_assets = _lookup_statement_value(balance_df, period_col, ("Current Assets",))
        curr_liab = _lookup_statement_value(balance_df, period_col, ("Current Liabilities",))
        if curr_assets is not None and curr_liab is not None:
            working_capital = curr_assets - curr_liab
        else:
            working_capital = 0.0

    shares = (
        _lookup_statement_value(
            income_df,
            period_col,
            ("Basic Average Shares", "Diluted Average Shares"),
        )
        or _lookup_statement_value(
            balance_df,
            period_col,
            ("Ordinary Shares Number", "Share Issued"),
        )
        or shares_fallback
    )
    basic_eps = _lookup_statement_value(income_df, period_col, ("Basic EPS", "Diluted EPS"))

    return {
        "revenue": max(0.0, revenue),
        "net_income": net_income,
        "operating_cf": operating_cf,
        "total_assets": total_assets,
        "total_liabilities": max(0.0, total_liab),
        "total_equity": total_equity,
        "short_term_debt": max(0.0, short_term_debt),
        "cash_equiv": max(0.0, cash_equiv),
        "retained_earnings": retained_earnings,
        "ebit": ebit,
        "working_capital": working_capital,
        "shares": shares if (shares is not None and shares > 0.0) else None,
        "basic_eps": basic_eps,
    }


def normalize_yfinance_financials(
    ticker: str,
    raw: RawYFinanceFinancials,
    *,
    as_of_date: date,
) -> list[dict[str, Any]]:
    """Convert raw ``yfinance`` quarterly & annual statements into IDX YTD Bronze rows.

    Because ``feat_distress_anomaly.sql`` annualizes IDX YTD cumulative flows by
    ``4.0 / fiscal_quarter``, standalone single-quarter ``yfinance`` flows are accumulated
    YTD within each ``fiscal_year`` (or scaled by ``fiscal_quarter`` when earlier quarters
    of that year are absent) while annual full-year statements map directly to ``Q4``.
    """
    norm_ticker = normalize_idx_ticker(ticker)
    if not norm_ticker:
        return []

    raw_ccy = str(raw.info.get("financialCurrency") or raw.info.get("currency") or "IDR").upper()
    currency = "USD" if raw_ccy == "USD" else "IDR"
    raw_shares = raw.info.get("sharesOutstanding")
    shares_fallback = (
        float(raw_shares)
        if isinstance(raw_shares, (int, float))
        and math.isfinite(float(raw_shares))
        and float(raw_shares) > 0.0
        else None
    )

    by_period: dict[tuple[int, int], tuple[bool, date, dict[str, float | None]]] = {}

    def _ingest_frame_set(
        income_df: pd.DataFrame,
        balance_df: pd.DataFrame,
        cashflow_df: pd.DataFrame,
        *,
        is_annual: bool,
    ) -> None:
        if income_df.empty or balance_df.empty:
            return
        common_cols = [c for c in income_df.columns if c in balance_df.columns]
        for col in common_cols:
            try:
                period_end = pd.Timestamp(str(col)).date()
            except (TypeError, ValueError):
                continue
            if period_end > as_of_date or period_end.year < 2000:
                continue
            fy = period_end.year
            fq = 4 if is_annual else max(1, min(4, (period_end.month - 1) // 3 + 1))
            snap = _extract_period_snapshot(
                income_df=income_df,
                balance_df=balance_df,
                cashflow_df=cashflow_df,
                period_col=col,
                shares_fallback=shares_fallback,
            )
            if snap is None:
                continue
            key = (fy, fq)
            # Prefer audited annual Q4 over standalone quarterly Q4 when both exist.
            if key in by_period and by_period[key][0] and not is_annual:
                continue
            by_period[key] = (is_annual, period_end, snap)

    _ingest_frame_set(raw.annual_income, raw.annual_balance, raw.annual_cashflow, is_annual=True)
    _ingest_frame_set(
        raw.quarterly_income, raw.quarterly_balance, raw.quarterly_cashflow, is_annual=False
    )

    # Accumulate standalone quarterly flow items into IDX YTD convention per fiscal_year.
    quarterly_by_year: dict[int, dict[int, dict[str, float | None]]] = {}
    for (fy, fq), (is_annual, _pe, snap) in by_period.items():
        if not is_annual:
            quarterly_by_year.setdefault(fy, {})[fq] = snap

    out: list[dict[str, Any]] = []
    for fy, fq in sorted(by_period.keys()):
        is_annual, period_end, snap = by_period[(fy, fq)]
        if is_annual:
            ytd_rev = float(snap["revenue"] or 0.0)
            ytd_ni = float(snap["net_income"] or 0.0)
            ytd_ocf = float(snap["operating_cf"] or 0.0)
            ytd_ebit = float(snap["ebit"] or 0.0)
            eps_val: float | None = snap["basic_eps"]
        else:
            yr_quarters = quarterly_by_year.get(fy, {})
            if all(q in yr_quarters for q in range(1, fq + 1)):
                ytd_rev = sum(float(yr_quarters[q]["revenue"] or 0.0) for q in range(1, fq + 1))
                ytd_ni = sum(float(yr_quarters[q]["net_income"] or 0.0) for q in range(1, fq + 1))
                ytd_ocf = sum(
                    float(yr_quarters[q]["operating_cf"] or 0.0) for q in range(1, fq + 1)
                )
                ytd_ebit = sum(float(yr_quarters[q]["ebit"] or 0.0) for q in range(1, fq + 1))
            else:
                ytd_rev = float(snap["revenue"] or 0.0) * fq
                ytd_ni = float(snap["net_income"] or 0.0) * fq
                ytd_ocf = float(snap["operating_cf"] or 0.0) * fq
                ytd_ebit = float(snap["ebit"] or 0.0) * fq
            eps_val = float(snap["basic_eps"]) * fq if snap["basic_eps"] is not None else None

        shares = snap["shares"]
        if shares is not None and shares > 0.0:
            eps_val = round(ytd_ni / shares, 4)

        filing_lag_days = 75 if is_annual else 45
        filing_dt = min(as_of_date, period_end + timedelta(days=filing_lag_days))
        if filing_dt.year < fy:
            filing_dt = date(fy, 1, 1)
        filing_iso = filing_dt.isoformat()

        total_assets = float(snap["total_assets"] or 0.0)
        filing_hash = hashlib.sha256(
            "|".join(
                (norm_ticker, str(fy), f"Q{fq}", filing_iso, f"{total_assets:.2f}", f"{ytd_ni:.2f}")
            ).encode("utf-8")
        ).hexdigest()

        out.append(
            {
                "ticker": norm_ticker,
                "fiscal_year": fy,
                "fiscal_quarter": fq,
                "filing_date": filing_iso,
                "revenue_idr": round(max(0.0, ytd_rev), 2),
                "net_income_idr": round(ytd_ni, 2),
                "operating_cf_idr": round(ytd_ocf, 2),
                "total_assets_idr": round(total_assets, 2),
                "total_liabilities_idr": round(float(snap["total_liabilities"] or 0.0), 2),
                "total_equity_idr": round(float(snap["total_equity"] or 0.0), 2),
                "short_term_debt_idr": round(float(snap["short_term_debt"] or 0.0), 2),
                "cash_and_equivalents_idr": round(float(snap["cash_equiv"] or 0.0), 2),
                "retained_earnings_idr": round(float(snap["retained_earnings"] or 0.0), 2),
                "ebit_idr": round(ytd_ebit, 2),
                "working_capital_idr": round(float(snap["working_capital"] or 0.0), 2),
                "eps": eps_val,
                "currency": currency,
                "filing_hash": filing_hash,
            }
        )
    return out


def _normalize_yfinance_ohlcv_frame(
    raw_df: pd.DataFrame,
    batch_tickers: Sequence[str],
) -> list[dict[str, Any]]:
    """Extract normalized OHLCV rows from either MultiIndex or flat yfinance frames."""
    rows: list[dict[str, Any]] = []
    if isinstance(raw_df.columns, pd.MultiIndex):
        top_levels = {str(x) for x in raw_df.columns.get_level_values(0)}
        for ticker in batch_tickers:
            yahoo_sym = to_yahoo_symbol(ticker)
            key = yahoo_sym if yahoo_sym in top_levels else (ticker if ticker in top_levels else "")
            if not key:
                continue
            sub_obj: Any = raw_df[key]
            if isinstance(sub_obj, pd.DataFrame):
                rows.extend(_extract_single_ticker_ohlcv(sub_obj, ticker))
    elif len(batch_tickers) == 1:
        rows.extend(_extract_single_ticker_ohlcv(raw_df, batch_tickers[0]))
    return rows


def _extract_single_ticker_ohlcv(sub_df: pd.DataFrame, ticker: str) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    col_map: dict[str, str] = {str(c).lower(): str(c) for c in sub_df.columns}
    open_col = col_map.get("open")
    high_col = col_map.get("high")
    low_col = col_map.get("low")
    close_col = col_map.get("close")
    vol_col = col_map.get("volume")
    adj_col = col_map.get("adj close") or col_map.get("adj_close")

    if (
        open_col is None
        or high_col is None
        or low_col is None
        or close_col is None
        or vol_col is None
    ):
        return out

    for idx_val, row in sub_df.iterrows():
        close_val = row[close_col]
        if pd.isna(close_val):
            continue
        trade_dt = pd.Timestamp(str(idx_val)).date().isoformat()
        adj_val = row[adj_col] if adj_col is not None and not pd.isna(row[adj_col]) else close_val
        vol_raw = row[vol_col]
        out.append(
            {
                "ticker": ticker,
                "trade_date": trade_dt,
                "open_price": float(row[open_col]),
                "high_price": float(row[high_col]),
                "low_price": float(row[low_col]),
                "close_price": float(close_val),
                "volume": 0 if pd.isna(vol_raw) else int(float(vol_raw)),
                "adj_close": float(adj_val),
                "source": "yfinance",
            }
        )
    return out
