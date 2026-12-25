"""Deterministic offline IDX seed fixtures for local sandbox runs and CI tests.

Covers Indonesian banking stocks (``BBCA``, ``BBRI``, ``BMRI``, ``BBNI``),
non-bank blue chips (``ASII``, ``TLKM``, ``UNVR``), and a distressed Notasi
Khusus / FCA issuer (``WSKT``) with multi-quarter history so Silver/Gold dbt
models and Phase 2 ML training work 100% offline.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

from pipelines.ingestion.idx_collector import (
    classify_disclosure_category,
    compute_filing_hash,
)
from pipelines.ingestion.market_collector import (
    DEFAULT_IDX_TICKERS,
    normalize_idx_ticker,
)

_TICKER_META: dict[str, dict[str, Any]] = {
    "BBCA": {
        "company_name": "PT Bank Central Asia Tbk",
        "sector": "Financials",
        "sub_sector": "Banks",
        "listing_board": "Main",
        "special_notations": [],
        "base_price": 9850.0,
        "volume": 52_400_000,
        "dividend_dps": 270.0,
    },
    "BBRI": {
        "company_name": "PT Bank Rakyat Indonesia (Persero) Tbk",
        "sector": "Financials",
        "sub_sector": "Banks",
        "listing_board": "Main",
        "special_notations": [],
        "base_price": 4620.0,
        "volume": 115_800_000,
        "dividend_dps": 315.0,
    },
    "BMRI": {
        "company_name": "PT Bank Mandiri (Persero) Tbk",
        "sector": "Financials",
        "sub_sector": "Banks",
        "listing_board": "Main",
        "special_notations": [],
        "base_price": 6150.0,
        "volume": 64_100_000,
        "dividend_dps": 350.0,
    },
    "BBNI": {
        "company_name": "PT Bank Negara Indonesia (Persero) Tbk",
        "sector": "Financials",
        "sub_sector": "Banks",
        "listing_board": "Main",
        "special_notations": [],
        "base_price": 4980.0,
        "volume": 38_500_000,
        "dividend_dps": 280.0,
    },
    "ASII": {
        "company_name": "PT Astra International Tbk",
        "sector": "Industrials",
        "sub_sector": "Multi-sector Holdings",
        "listing_board": "Main",
        "special_notations": [],
        "base_price": 5075.0,
        "volume": 41_200_000,
        "dividend_dps": 420.0,
    },
    "TLKM": {
        "company_name": "PT Telkom Indonesia (Persero) Tbk",
        "sector": "Infrastructures",
        "sub_sector": "Telecommunication",
        "listing_board": "Main",
        "special_notations": [],
        "base_price": 2780.0,
        "volume": 79_300_000,
        "dividend_dps": 178.5,
    },
    "UNVR": {
        "company_name": "PT Unilever Indonesia Tbk",
        "sector": "Consumer Non-Cyclicals",
        "sub_sector": "Personal Care Products",
        "listing_board": "Main",
        "special_notations": [],
        "base_price": 2150.0,
        "volume": 19_600_000,
        "dividend_dps": 130.0,
    },
    "WSKT": {
        "company_name": "PT Waskita Karya (Persero) Tbk",
        "sector": "Infrastructures",
        "sub_sector": "Heavy Constructions & Civil Engineering",
        "listing_board": "Watchlist",
        "special_notations": ["E", "L", "X"],
        "base_price": 202.0,
        "volume": 4_100_000,
        "dividend_dps": 0.0,
    },
}


def build_fixture_ohlcv(
    tickers: Sequence[str] = DEFAULT_IDX_TICKERS,
    *,
    as_of_date: date,
    days: int = 5,
) -> pd.DataFrame:
    """Generate deterministic daily OHLCV rows ending at ``as_of_date``."""
    records: list[dict[str, Any]] = []
    for raw in tickers:
        ticker = normalize_idx_ticker(raw)
        meta = _TICKER_META.get(ticker, _TICKER_META["ASII"])
        base = float(meta["base_price"])
        vol_base = int(meta["volume"])

        for offset in range(days - 1, -1, -1):
            dt = as_of_date - timedelta(days=offset)
            step = (days - 1 - offset) * 10.0
            open_p = round(base + step - 15.0, 2)
            close_p = round(base + step, 2)
            high_p = round(max(open_p, close_p) + 25.0, 2)
            low_p = round(max(50.0, min(open_p, close_p) - 20.0), 2)
            records.append(
                {
                    "ticker": ticker,
                    "trade_date": dt.isoformat(),
                    "open_price": open_p,
                    "high_price": high_p,
                    "low_price": low_p,
                    "close_price": close_p,
                    "volume": vol_base + offset * 250_000,
                    "adj_close": close_p,
                    "source": "fixtures",
                }
            )
    return pd.DataFrame(records)


def build_fixture_financials(
    tickers: Sequence[str] = DEFAULT_IDX_TICKERS,
    *,
    fiscal_year: int = 2026,
    fiscal_quarter: int = 3,
    as_of_date: date | None = None,
) -> pd.DataFrame:
    """Generate deterministic quarterly financial statement rows with non-future filing dates."""
    records: list[dict[str, Any]] = []
    candidate_dt = date(fiscal_year, min(12, fiscal_quarter * 3 + 1), 28)
    if as_of_date is not None and candidate_dt > as_of_date:
        # Never emit a filing_date in the future relative to as_of_date (keeps PIT joins valid).
        clamped = min(candidate_dt, as_of_date)
        candidate_dt = max(clamped, date(fiscal_year, 1, 1))
    filing_dt = candidate_dt.isoformat()

    for raw in tickers:
        ticker = normalize_idx_ticker(raw)
        if ticker == "WSKT":
            rev = 7_800_000_000_000.0
            ni = -2_450_000_000_000.0
            ocf = -1_150_000_000_000.0
            assets = 84_000_000_000_000.0
            liab = 90_500_000_000_000.0
            eq = -6_500_000_000_000.0
            st_debt = 18_200_000_000_000.0
            cash = 1_100_000_000_000.0
            ret_earn = -14_000_000_000_000.0
            ebit = -900_000_000_000.0
            wc = -9_500_000_000_000.0
            eps = -85.0
        elif ticker in {"BBCA", "BBRI", "BMRI", "BBNI"}:
            rev = 78_000_000_000_000.0
            ni = 41_200_000_000_000.0
            ocf = 46_500_000_000_000.0
            assets = 1_450_000_000_000_000.0
            liab = 1_190_000_000_000_000.0
            eq = 260_000_000_000_000.0
            st_debt = 35_000_000_000_000.0
            cash = 95_000_000_000_000.0
            ret_earn = 195_000_000_000_000.0
            ebit = 52_000_000_000_000.0
            wc = 60_000_000_000_000.0
            eps = 335.0
        else:
            rev = 245_000_000_000_000.0
            ni = 25_800_000_000_000.0
            ocf = 31_400_000_000_000.0
            assets = 445_000_000_000_000.0
            liab = 195_000_000_000_000.0
            eq = 250_000_000_000_000.0
            st_debt = 28_000_000_000_000.0
            cash = 48_000_000_000_000.0
            ret_earn = 180_000_000_000_000.0
            ebit = 36_000_000_000_000.0
            wc = 54_000_000_000_000.0
            eps = 637.0

        f_hash = compute_filing_hash(
            ticker, str(fiscal_year), f"Q{fiscal_quarter}", filing_dt, str(assets), str(ni)
        )
        records.append(
            {
                "ticker": ticker,
                "fiscal_year": fiscal_year,
                "fiscal_quarter": fiscal_quarter,
                "filing_date": filing_dt,
                "revenue_idr": rev,
                "net_income_idr": ni,
                "operating_cf_idr": ocf,
                "total_assets_idr": assets,
                "total_liabilities_idr": liab,
                "total_equity_idr": eq,
                "short_term_debt_idr": st_debt,
                "cash_and_equivalents_idr": cash,
                "retained_earnings_idr": ret_earn,
                "ebit_idr": ebit,
                "working_capital_idr": wc,
                "eps": eps,
                "currency": "IDR",
                "filing_hash": f_hash,
            }
        )
    return pd.DataFrame(records)


def build_fixture_dividends(
    tickers: Sequence[str] = DEFAULT_IDX_TICKERS,
    *,
    year: int = 2026,
) -> pd.DataFrame:
    """Generate deterministic cash dividend calendar rows."""
    records: list[dict[str, Any]] = []
    for raw in tickers:
        ticker = normalize_idx_ticker(raw)
        meta = _TICKER_META.get(ticker, _TICKER_META["ASII"])
        dps = float(meta["dividend_dps"])
        if dps <= 0:
            continue
        cum_dt = date(year, 11, 10)
        ex_dt = date(year, 11, 11)
        rec_dt = date(year, 11, 12)
        pay_dt = date(year, 11, 28)
        records.append(
            {
                "ticker": ticker,
                "action_type": "CASH_DIVIDEND",
                "fiscal_year": float(year),
                "dividend_per_share": dps,
                "split_ratio": None,
                "currency": "IDR",
                "cum_date": cum_dt.isoformat(),
                "ex_date": ex_dt.isoformat(),
                "recording_date": rec_dt.isoformat(),
                "payment_date": pay_dt.isoformat(),
                "payout_ratio_pct": 55.0,
            }
        )
    return pd.DataFrame(records)


def build_fixture_disclosures(
    tickers: Sequence[str] = DEFAULT_IDX_TICKERS,
    *,
    as_of_date: date,
) -> pd.DataFrame:
    """Generate deterministic IDX announcement/disclosure rows."""
    records: list[dict[str, Any]] = []
    pub_iso = f"{as_of_date.isoformat()}T17:15:00+07:00"
    for raw in tickers:
        ticker = normalize_idx_ticker(raw)
        if ticker == "WSKT":
            title = f"Informasi Permohonan PKPU dan Restrukturisasi Utang {ticker}"
        else:
            title = f"Penyampaian Laporan Keuangan Interim Kuartal III {ticker}"
        disc_id = f"IDX-{as_of_date.strftime('%Y%m%d')}-{ticker}"
        f_hash = compute_filing_hash(disc_id, ticker, pub_iso, title)
        records.append(
            {
                "disclosure_id": disc_id,
                "ticker": ticker,
                "published_at": pub_iso,
                "title": title,
                "category": classify_disclosure_category(title),
                "attachment_url": f"https://www.idx.co.id/StaticData/News/{disc_id}.pdf",
                "filing_hash": f_hash,
                "source": "fixtures",
            }
        )
    return pd.DataFrame(records)


def build_fixture_special_monitoring(
    tickers: Sequence[str] = DEFAULT_IDX_TICKERS,
    *,
    as_of_date: date,
) -> pd.DataFrame:
    """Generate deterministic IDX company board & Notasi Khusus / FCA rows."""
    records: list[dict[str, Any]] = []
    for raw in tickers:
        ticker = normalize_idx_ticker(raw)
        meta = _TICKER_META.get(
            ticker,
            {
                "company_name": f"PT {ticker} Tbk",
                "sector": "Industrials",
                "sub_sector": "General",
                "listing_board": "Main",
                "special_notations": [],
            },
        )
        notations: list[str] = list(meta["special_notations"])
        board = str(meta["listing_board"])
        records.append(
            {
                "ticker": ticker,
                "company_name": str(meta["company_name"]),
                "as_of_date": as_of_date.isoformat(),
                "listing_board": board,
                "special_notations": json.dumps(notations),
                "is_fca_monitoring": board == "Watchlist" or ("X" in notations),
                "sector": str(meta["sector"]),
                "sub_sector": str(meta["sub_sector"]),
            }
        )
    return pd.DataFrame(records)


_TICKER_SCALE: dict[str, tuple[float, float]] = {
    "BBCA": (1.00, 1.08),
    "BBRI": (1.18, 1.06),
    "BMRI": (1.12, 1.09),
    "BBNI": (0.68, 1.05),
    "ASII": (1.00, 1.06),
    "TLKM": (0.62, 1.04),
    "UNVR": (0.19, 1.03),
    "WSKT": (1.00, 0.82),
}


def _quarter_filing_date(fiscal_year: int, fiscal_quarter: int) -> date:
    if fiscal_quarter == 1:
        return date(fiscal_year, 4, 28)
    if fiscal_quarter == 2:
        return date(fiscal_year, 7, 29)
    if fiscal_quarter == 3:
        return date(fiscal_year, 10, 28)
    return date(fiscal_year + 1, 3, 25)


def build_multi_period_fixture_bundle(
    tickers: Sequence[str] = DEFAULT_IDX_TICKERS,
    *,
    as_of_date: date = date(2026, 11, 28),
) -> dict[str, pd.DataFrame]:
    """Build multi-year (2024 Q1 - 2026 Q3) Bronze fixtures for dbt Silver/Gold & ML."""
    periods: list[tuple[int, int]] = [
        (2024, 1),
        (2024, 2),
        (2024, 3),
        (2024, 4),
        (2025, 1),
        (2025, 2),
        (2025, 3),
        (2025, 4),
        (2026, 1),
        (2026, 2),
        (2026, 3),
    ]
    norm_tickers = [normalize_idx_ticker(t) for t in tickers if normalize_idx_ticker(t)]

    fin_records: list[dict[str, Any]] = []
    filing_dates: set[date] = set()
    for fy, fq in periods:
        f_dt = _quarter_filing_date(fy, fq)
        filing_dates.add(f_dt)
        ytd_frac = fq / 3.0
        year_offset = fy - 2024

        base_df = build_fixture_financials(norm_tickers, fiscal_year=fy, fiscal_quarter=fq)
        for row in base_df.to_dict(orient="records"):
            tkr = str(row["ticker"])
            size_mult, yoy_mult = _TICKER_SCALE.get(tkr, (1.0, 1.05))
            growth = yoy_mult**year_offset
            flow_scale = round(size_mult * growth * ytd_frac, 6)
            stock_scale = round(size_mult * (growth if tkr != "WSKT" else (1.02**year_offset)), 6)

            rev = round(float(row["revenue_idr"]) * flow_scale, 2)
            ni = round(float(row["net_income_idr"]) * flow_scale, 2)
            ocf = round(float(row["operating_cf_idr"]) * flow_scale, 2)
            ebit = round(float(row["ebit_idr"]) * flow_scale, 2)
            eps = round(float(row["eps"]) * (growth * ytd_frac), 4)

            assets = round(float(row["total_assets_idr"]) * stock_scale, 2)
            liab = round(float(row["total_liabilities_idr"]) * stock_scale, 2)
            eq = (
                round(assets - liab, 2)
                if tkr != "WSKT"
                else round(float(row["total_equity_idr"]) * (1.12**year_offset), 2)
            )
            if tkr == "WSKT":
                liab = round(assets - eq, 2)
            st_debt = round(float(row["short_term_debt_idr"]) * stock_scale, 2)
            cash = round(float(row["cash_and_equivalents_idr"]) * stock_scale, 2)
            ret_earn = round(
                float(row["retained_earnings_idr"])
                * (stock_scale if tkr != "WSKT" else (1.10**year_offset)),
                2,
            )
            wc = round(float(row["working_capital_idr"]) * stock_scale, 2)
            f_iso = f_dt.isoformat()
            f_hash = compute_filing_hash(tkr, str(fy), f"Q{fq}", f_iso, str(assets), str(ni))

            fin_records.append(
                {
                    "ticker": tkr,
                    "fiscal_year": fy,
                    "fiscal_quarter": fq,
                    "filing_date": f_iso,
                    "revenue_idr": rev,
                    "net_income_idr": ni,
                    "operating_cf_idr": ocf,
                    "total_assets_idr": assets,
                    "total_liabilities_idr": liab,
                    "total_equity_idr": eq,
                    "short_term_debt_idr": st_debt,
                    "cash_and_equivalents_idr": cash,
                    "retained_earnings_idr": ret_earn,
                    "ebit_idr": ebit,
                    "working_capital_idr": wc,
                    "eps": eps,
                    "currency": "IDR",
                    "filing_hash": f_hash,
                }
            )

    price_frames: list[pd.DataFrame] = [
        build_fixture_ohlcv(norm_tickers, as_of_date=dt, days=1) for dt in sorted(filing_dates)
    ]
    price_frames.append(build_fixture_ohlcv(norm_tickers, as_of_date=as_of_date, days=5))
    ohlcv_df = (
        pd.concat(price_frames, ignore_index=True)
        .drop_duplicates(subset=["ticker", "trade_date"], keep="last")
        .sort_values(by=["ticker", "trade_date"])
        .reset_index(drop=True)
    )

    div_frames: list[pd.DataFrame] = []
    for yr, mult in ((2023, 0.82), (2024, 0.88), (2025, 0.94), (2026, 1.00)):
        yr_df = build_fixture_dividends(norm_tickers, year=yr)
        yr_df["dividend_per_share"] = (yr_df["dividend_per_share"] * mult).round(4)
        div_frames.append(yr_df)
    dividends_df = pd.concat(div_frames, ignore_index=True)

    return {
        "bronze_idx_ohlcv": ohlcv_df,
        "bronze_idx_financials_raw": pd.DataFrame(fin_records),
        "bronze_idx_dividends_raw": dividends_df,
        "bronze_idx_disclosures_raw": build_fixture_disclosures(
            norm_tickers, as_of_date=as_of_date
        ),
        "bronze_idx_special_monitoring": build_fixture_special_monitoring(
            norm_tickers, as_of_date=as_of_date
        ),
    }


def export_dbt_seed_fixtures(
    seeds_dir: Path,
    *,
    tickers: Sequence[str] = DEFAULT_IDX_TICKERS,
    as_of_date: date = date(2026, 11, 28),
) -> dict[str, Path]:
    """Write deterministic CSV seed files for offline ``dbt-duckdb`` runs and CI."""
    seeds_dir.mkdir(parents=True, exist_ok=True)
    bundle = build_multi_period_fixture_bundle(tickers, as_of_date=as_of_date)
    written: dict[str, Path] = {}
    for name, df in bundle.items():
        out_path = seeds_dir / f"{name}.csv"
        df.to_csv(out_path, index=False)
        written[name] = out_path
    return written
