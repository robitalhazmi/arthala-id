"""Ground-truth financial distress & accounting anomaly label builder (Task 2.1).

Implements Section 6.2 of ``docs/Implementation_Plan.md`` and ``AGENTS.md`` §5.3:
- Loads Gold point-in-time features (``feat_distress_anomaly``), Silver financials &
  stock master (``fct_quarterly_financials``, ``dim_tickers``), and Bronze event history
  (``idx_special_monitoring``, ``idx_disclosures_raw``) from DuckDB or S3/B2/R2 Parquet.
- Constructs strictly causal forward-horizon ground-truth labels ``y in {0, 1}`` over
  ``[filing_date, filing_date + horizon_days]`` (default 365 days) across three signals:
  1. **IDX Notasi Khusus / FCA:** negative special notations (``B, M, E, S, A, D, L, C, Q, X``)
     or ``Watchlist`` / ``is_fca_monitoring`` designation (ignoring neutral governance codes
     such as MVS ``I`` / ``K`` / ``N``).
  2. **Delisting / Bankruptcy / PKPU Notices:** matching IDX disclosures or delisted
     inactive stock master flags.
  3. **Severe Earnings & Cash-Flow Collapse:** future quarterly filing within the horizon
     showing ``> 50%`` YoY net-income collapse (or ``> 50%`` deeper net loss) combined
     with negative operating cash flow (``operating_cf_idr < 0``).
- Tracks right-censoring via ``is_label_mature`` and provides strict chronological
  time-based split and expanding-window CV utilities with zero lookahead leakage.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import math
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, Protocol

import boto3
import duckdb
import pandas as pd
import pandera.pandas as pa
import structlog
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
from dotenv import dotenv_values
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from pipelines.ingestion.contracts import FINITE_CHECK, IDX_TICKER_REGEX, R2StorageSettings
from pipelines.ingestion.market_collector import normalize_idx_ticker

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

# Official BEI / IDX negative distress & accounting special notations (excludes neutral
# dual-class / MVS governance notations like 'I', 'K', 'N').
NEGATIVE_IDX_NOTATIONS: frozenset[str] = frozenset(
    {"B", "M", "E", "S", "A", "D", "L", "C", "Q", "X"}
)

DEFAULT_HORIZON_DAYS = 365
DEFAULT_EARNINGS_COLLAPSE_THRESHOLD = -0.50

# Canonical leak-free ML feature columns from Gold `feat_distress_anomaly`.
# Explicitly EXCLUDES target-adjacent metadata (`is_fca_monitoring`) and future dates.
MODEL_FEATURE_COLUMNS: tuple[str, ...] = (
    "is_banking_sector",
    "annualized_eps",
    "per_ttm",
    "pbv",
    "roe_pct",
    "der",
    "leverage_assets_ratio",
    "equity_to_assets_ratio",
    "rev_growth_yoy_pct",
    "net_inc_growth_yoy_pct",
    "dividend_yield_pct",
    "dividend_streak_3y",
    "accruals_ratio",
    "altman_z_score",
    "beneish_m_score",
    "short_term_debt_pressure",
    "altman_z_sector_pct",
    "roe_sector_pct",
    "der_sector_pct",
    "accruals_sector_pct",
    "beneish_m_sector_pct",
)

_DELISTING_DISTRESS_PATTERN = re.compile(
    r"\b("
    r"delisting|penghapusan\s+pencatatan|forced\s+delisting|potensi\s+delisting|"
    r"suspensi\s+efek|penghentian\s+sementara\s+perdagangan|"
    r"pailit|kepailitan|bankrupt(?:cy)?|"
    r"pkpu|penundaan\s+kewajiban\s+pembayaran\s+utang|"
    r"gagal\s+bayar|default\s+(?:obligasi|utang|pembayaran)"
    r")\b",
    re.IGNORECASE,
)


class LabelBuilderSettings(BaseSettings):
    """Configuration for loading Lakehouse history and writing labeled training Parquet."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = Field(default="local", alias="APP_ENV")
    dbt_duckdb_path: str = Field(default="", alias="DBT_DUCKDB_PATH")
    r2_endpoint_url: str = Field(default="http://localhost:9000", alias="R2_ENDPOINT_URL")
    r2_access_key_id: str = Field(default="arthala", alias="R2_ACCESS_KEY_ID")
    r2_secret_access_key: str = Field(default="password", alias="R2_SECRET_ACCESS_KEY")
    r2_bucket: str = Field(default="arthala-lakehouse", alias="R2_BUCKET")
    r2_region: str = Field(default="auto", alias="R2_REGION")

    def to_r2_storage_settings(self) -> R2StorageSettings:
        """Convert settings to ``R2StorageSettings`` for S3 reads and Parquet writes."""
        return R2StorageSettings(
            R2_ENDPOINT_URL=self.r2_endpoint_url,
            R2_ACCESS_KEY_ID=self.r2_access_key_id,
            R2_SECRET_ACCESS_KEY=self.r2_secret_access_key,
            R2_BUCKET=self.r2_bucket,
            R2_REGION=self.r2_region,
        )


@dataclass(frozen=True, slots=True)
class LabelInputBundle:
    """Historical Gold, Silver, and Bronze frames required to build ground-truth labels."""

    features_df: pd.DataFrame
    financials_df: pd.DataFrame
    special_monitoring_df: pd.DataFrame
    disclosures_df: pd.DataFrame
    dim_tickers_df: pd.DataFrame


@dataclass(frozen=True, slots=True)
class LabelDatasetSummary:
    """Summary statistics and reproducibility metadata for a built training dataset."""

    rows_total: int
    rows_mature: int
    positives_total: int
    positives_fca: int
    positives_delisting: int
    positives_earnings_cf: int
    positive_rate: float
    min_filing_date: str | None
    max_filing_date: str | None
    label_cutoff_date: str
    horizon_days: int
    dataset_sha256: str
    output_uri: str | None = None


@dataclass(frozen=True, slots=True)
class TimeSplitResult:
    """Chronologically ordered train / validation / test partitions with zero date overlap."""

    train_df: pd.DataFrame
    val_df: pd.DataFrame
    test_df: pd.DataFrame


@dataclass(frozen=True, slots=True)
class TimeCVFold:
    """Single expanding-window time-series cross-validation fold."""

    fold_index: int
    train_df: pd.DataFrame
    val_df: pd.DataFrame
    train_max_date: date
    val_min_date: date
    val_max_date: date


class LabelSourceReaderProtocol(Protocol):
    """Protocol for loading Gold/Silver/Bronze historical tables for label construction."""

    def load_label_inputs(self) -> LabelInputBundle: ...


class S3ReadWriteListProtocol(Protocol):
    """Minimal S3 client protocol for listing, reading, and uploading Parquet files."""

    def list_objects_v2(self, *, Bucket: str, Prefix: str) -> dict[str, Any]: ...  # noqa: N803

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]: ...  # noqa: N803

    def put_object(
        self,
        *,
        Bucket: str,  # noqa: N803
        Key: str,  # noqa: N803
        Body: bytes,  # noqa: N803
        ContentType: str = ...,  # noqa: N803
    ) -> Any: ...


def _check_causal_event_window(df: pd.DataFrame) -> pd.Series[bool]:
    """Ensure ``first_event_date`` (when present) falls inside ``[filing_date, +horizon]``."""
    if df.empty or "first_event_date" not in df.columns:
        return pd.Series(dtype=bool)
    f_dates = pd.to_datetime(df["filing_date"])
    e_dates = pd.to_datetime(df["first_event_date"], errors="coerce")
    horizons = pd.to_timedelta(df["horizon_days"].astype(int), unit="D")
    has_event = e_dates.notna()
    in_bounds = (e_dates >= f_dates) & (e_dates <= (f_dates + horizons))
    return (~has_event) | in_bounds


def _check_positive_label_consistency(df: pd.DataFrame) -> pd.Series[bool]:
    """Ensure ``label_distress`` equals the logical OR of the three sub-labels."""
    if df.empty:
        return pd.Series(dtype=bool)
    combined = (
        (df["label_fca_notation"].astype(int) == 1)
        | (df["label_delisting_notice"].astype(int) == 1)
        | (df["label_earnings_cf_collapse"].astype(int) == 1)
    ).astype(int)
    return df["label_distress"].astype(int) == combined


TrainingDatasetSchema = pa.DataFrameSchema(
    name="TrainingDatasetSchema",
    columns={
        "feature_key": pa.Column(
            str,
            checks=pa.Check.str_length(min_value=1),
            nullable=False,
            unique=True,
            coerce=True,
        ),
        "ticker": pa.Column(
            str,
            checks=pa.Check.str_matches(IDX_TICKER_REGEX),
            nullable=False,
            coerce=True,
        ),
        "fiscal_year": pa.Column(
            int,
            checks=pa.Check.in_range(2000, 2100),
            nullable=False,
            coerce=True,
        ),
        "fiscal_quarter": pa.Column(
            int,
            checks=pa.Check.isin([1, 2, 3, 4]),
            nullable=False,
            coerce=True,
        ),
        "filing_date": pa.Column(
            pa.DateTime,
            nullable=False,
            coerce=True,
        ),
        "horizon_days": pa.Column(
            int,
            checks=pa.Check.gt(0),
            nullable=False,
            coerce=True,
        ),
        "label_distress": pa.Column(
            int,
            checks=pa.Check.isin([0, 1]),
            nullable=False,
            coerce=True,
        ),
        "label_fca_notation": pa.Column(
            int,
            checks=pa.Check.isin([0, 1]),
            nullable=False,
            coerce=True,
        ),
        "label_delisting_notice": pa.Column(
            int,
            checks=pa.Check.isin([0, 1]),
            nullable=False,
            coerce=True,
        ),
        "label_earnings_cf_collapse": pa.Column(
            int,
            checks=pa.Check.isin([0, 1]),
            nullable=False,
            coerce=True,
        ),
        "label_reasons": pa.Column(
            str,
            checks=pa.Check.str_length(min_value=1),
            nullable=False,
            coerce=True,
        ),
        "is_label_mature": pa.Column(
            bool,
            nullable=False,
            coerce=True,
        ),
        "altman_z_score": pa.Column(
            float,
            checks=FINITE_CHECK,
            nullable=False,
            coerce=True,
        ),
        "beneish_m_score": pa.Column(
            float,
            checks=FINITE_CHECK,
            nullable=False,
            coerce=True,
        ),
        "accruals_ratio": pa.Column(
            float,
            checks=FINITE_CHECK,
            nullable=False,
            coerce=True,
        ),
        "short_term_debt_pressure": pa.Column(
            float,
            checks=[FINITE_CHECK, pa.Check.ge(0.0)],
            nullable=False,
            coerce=True,
        ),
    },
    checks=[
        pa.Check(
            _check_causal_event_window,
            name="causal_event_window_valid",
            error="first_event_date must lie within [filing_date, filing_date + horizon_days]",
        ),
        pa.Check(
            _check_positive_label_consistency,
            name="label_distress_matches_sublabels",
            error="label_distress must equal logical OR of the three ground-truth criteria",
        ),
    ],
    strict=False,
)


def assert_local_r2_endpoint(endpoint_url: str) -> None:
    """Abort if ``--env local`` points at a non-localhost S3/R2 endpoint."""
    lowered = endpoint_url.lower()
    if "localhost" not in lowered and "127.0.0.1" not in lowered:
        raise RuntimeError(
            "Refusing to run '--env local' because R2_ENDPOINT_URL points to a non-local host: "
            f"{endpoint_url}"
        )


def _to_date(val: Any) -> date | None:
    if val is None or val is pd.NA:
        return None
    if isinstance(val, float) and (math.isnan(val) or not math.isfinite(val)):
        return None
    if isinstance(val, pd.Timestamp):
        return val.date()
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    raw = str(val).strip()
    if not raw or raw.lower() in {"nat", "none", "nan"}:
        return None
    try:
        return date.fromisoformat(raw[:10])
    except ValueError:
        parsed = pd.to_datetime(raw, errors="coerce")
        return None if pd.isna(parsed) else parsed.date()


def _to_float(val: Any) -> float | None:
    if val is None or val is pd.NA:
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def parse_idx_notations(val: Any) -> tuple[str, ...]:
    """Parse IDX ``special_notations`` from list, array, JSON array string, or CSV text."""
    if val is None or val is pd.NA:
        return ()
    if isinstance(val, float) and math.isnan(val):
        return ()
    if hasattr(val, "tolist") and not isinstance(val, (str, bytes)):
        val = val.tolist()
    if isinstance(val, (list, tuple, set)):
        cleaned = [str(x).strip().upper() for x in val if x is not None and str(x).strip()]
        return tuple(sorted(set(cleaned)))
    if isinstance(val, str):
        stripped = val.strip()
        if not stripped or stripped == "[]":
            return ()
        try:
            loaded = json.loads(stripped)
            if isinstance(loaded, list):
                cleaned = [str(x).strip().upper() for x in loaded if str(x).strip()]
                return tuple(sorted(set(cleaned)))
        except json.JSONDecodeError:
            pass
        parts = stripped.strip("[]").split(",")
        cleaned = [p.strip(" '\"").upper() for p in parts if p.strip(" '\"")]
        return tuple(sorted(set(cleaned)))
    return ()


def extract_negative_notations(notations: Sequence[str]) -> tuple[str, ...]:
    """Filter parsed IDX special notations down to financial-distress codes."""
    return tuple(
        sorted({code.upper() for code in notations if code.upper() in NEGATIVE_IDX_NOTATIONS})
    )


def is_delisting_or_distress_disclosure(title: str, category: str | None = None) -> bool:
    """Return ``True`` when an IDX disclosure title/category signals delisting, PKPU, or default."""
    text = (title or "").strip()
    if text and _DELISTING_DISTRESS_PATTERN.search(text):
        return True
    cat = (category or "").strip().upper()
    return cat in {"DELISTING", "BANKRUPTCY", "PKPU", "SUSPENSION"}


def _build_monitoring_index(
    monitoring_df: pd.DataFrame,
) -> dict[str, list[tuple[date, tuple[str, ...], bool]]]:
    """Index negative IDX special monitoring / FCA events by normalized ticker."""
    index: dict[str, list[tuple[date, tuple[str, ...], bool]]] = {}
    if monitoring_df.empty:
        return index

    for row in monitoring_df.to_dict(orient="records"):
        tkr = normalize_idx_ticker(str(row.get("ticker", "")))
        ev_date = _to_date(row.get("as_of_date"))
        if not tkr or ev_date is None:
            continue
        raw_notations = row.get("special_notations")
        if raw_notations is None and "special_notations_raw" in row:
            raw_notations = row.get("special_notations_raw")
        notations = parse_idx_notations(raw_notations)
        neg_notations = extract_negative_notations(notations)
        board = str(row.get("listing_board") or "").strip().lower()
        is_fca_flag = bool(row.get("is_fca_monitoring", False)) or board == "watchlist"

        if is_fca_flag or bool(neg_notations):
            index.setdefault(tkr, []).append((ev_date, neg_notations, is_fca_flag))

    for events in index.values():
        events.sort(key=lambda item: item[0])
    return index


def _build_delisting_disclosure_index(
    disclosures_df: pd.DataFrame,
    dim_tickers_df: pd.DataFrame,
) -> tuple[dict[str, list[date]], dict[str, date | None]]:
    """Index delisting/PKPU disclosure dates and inactive/delisted stock master entries."""
    disc_index: dict[str, list[date]] = {}
    if not disclosures_df.empty:
        for row in disclosures_df.to_dict(orient="records"):
            tkr = normalize_idx_ticker(str(row.get("ticker", "")))
            pub_date = _to_date(row.get("published_at"))
            if not tkr or pub_date is None:
                continue
            title = str(row.get("title") or "")
            cat = str(row.get("category") or "")
            if is_delisting_or_distress_disclosure(title, cat):
                disc_index.setdefault(tkr, []).append(pub_date)
    for dates in disc_index.values():
        dates.sort()

    inactive_tickers: dict[str, date | None] = {}
    if not dim_tickers_df.empty:
        for row in dim_tickers_df.to_dict(orient="records"):
            tkr = normalize_idx_ticker(str(row.get("ticker", "")))
            if not tkr:
                continue
            active_raw = row.get("is_active", True)
            if active_raw is False or str(active_raw).strip().lower() == "false":
                inactive_tickers[tkr] = _to_date(row.get("as_of_date") or row.get("updated_at"))

    return disc_index, inactive_tickers


def _build_earnings_cf_collapse_index(
    financials_df: pd.DataFrame,
    *,
    collapse_threshold: float = DEFAULT_EARNINGS_COLLAPSE_THRESHOLD,
) -> dict[str, list[date]]:
    """Identify filing dates with ``> 50%`` YoY earnings collapse AND negative operating CF."""
    collapse_index: dict[str, list[date]] = {}
    if financials_df.empty:
        return collapse_index

    lookup: dict[tuple[str, int, int], tuple[date, float, float]] = {}
    rows_clean: list[tuple[str, int, int, date, float, float]] = []

    for row in financials_df.to_dict(orient="records"):
        tkr = normalize_idx_ticker(str(row.get("ticker", "")))
        fy = _to_float(row.get("fiscal_year"))
        fq = _to_float(row.get("fiscal_quarter"))
        f_dt = _to_date(row.get("filing_date"))
        ni = _to_float(row.get("net_income_idr"))
        ocf = _to_float(row.get("operating_cf_idr"))
        if not tkr or fy is None or fq is None or f_dt is None or ni is None or ocf is None:
            continue
        fy_i = round(fy)
        fq_i = round(fq)
        lookup[(tkr, fy_i, fq_i)] = (f_dt, ni, ocf)
        rows_clean.append((tkr, fy_i, fq_i, f_dt, ni, ocf))

    for tkr, fy_i, fq_i, f_dt, ni, ocf in rows_clean:
        if ocf >= 0.0:
            continue
        prev = lookup.get((tkr, fy_i - 1, fq_i))
        if prev is None:
            continue
        prev_dt, prev_ni, _ = prev
        if prev_dt > f_dt:
            continue

        # Case A: positive prior-year earnings dropped by > 50% (e.g. +100 -> +40 or -20)
        collapsed_from_profit = prev_ni > 0.0 and ((ni - prev_ni) / prev_ni) < collapse_threshold
        # Case B: prior-year loss deepened by > 50% (e.g. -100 -> -160)
        deepened_loss = prev_ni < 0.0 and ni < prev_ni * (1.0 + abs(collapse_threshold))
        if collapsed_from_profit or deepened_loss:
            collapse_index.setdefault(tkr, []).append(f_dt)

    for dates in collapse_index.values():
        dates.sort()
    return collapse_index


def compute_dataset_watermark(df: pd.DataFrame) -> str:
    """Compute a deterministic SHA-256 content hash over sorted key/target columns."""
    if df.empty:
        return hashlib.sha256(b"empty-training-dataset").hexdigest()
    key_cols = [
        c
        for c in (
            "feature_key",
            "filing_date",
            "label_distress",
            "label_reasons",
            "is_label_mature",
            "altman_z_score",
            "beneish_m_score",
        )
        if c in df.columns
    ]
    ordered = df.sort_values(by=["filing_date", "ticker", "fiscal_year", "fiscal_quarter"])
    payload = ordered[key_cols].to_csv(index=False).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def build_labeled_training_dataset(
    bundle: LabelInputBundle,
    *,
    horizon_days: int = DEFAULT_HORIZON_DAYS,
    label_cutoff_date: date | None = None,
    earnings_collapse_threshold: float = DEFAULT_EARNINGS_COLLAPSE_THRESHOLD,
    validate_contract: bool = True,
) -> tuple[pd.DataFrame, LabelDatasetSummary]:
    """Join Gold features with causal forward-horizon ground-truth distress labels.

    Parameters
    ----------
    bundle:
        Historical Gold features, Silver financials & stock master, and Bronze events.
    horizon_days:
        Forward observation window length in calendar days (default ``365``).
    label_cutoff_date:
        Latest observed event date used to mark right-censored observations via
        ``is_label_mature``. Defaults to max date across monitoring, disclosures, and filings.
    earnings_collapse_threshold:
        YoY earnings change cutoff (default ``-0.50``, i.e. ``> 50%`` drop).
    validate_contract:
        Validate output DataFrame against ``TrainingDatasetSchema`` via Pandera.
    """
    if horizon_days <= 0:
        raise ValueError(f"horizon_days must be > 0, got {horizon_days}")

    features_df = bundle.features_df.copy()
    if features_df.empty:
        resolved_cutoff = label_cutoff_date or datetime.now(tz=UTC).date()
        empty_summary = LabelDatasetSummary(
            rows_total=0,
            rows_mature=0,
            positives_total=0,
            positives_fca=0,
            positives_delisting=0,
            positives_earnings_cf=0,
            positive_rate=0.0,
            min_filing_date=None,
            max_filing_date=None,
            label_cutoff_date=resolved_cutoff.isoformat(),
            horizon_days=horizon_days,
            dataset_sha256=compute_dataset_watermark(features_df),
        )
        return features_df, empty_summary

    monitoring_index = _build_monitoring_index(bundle.special_monitoring_df)
    delisting_index, inactive_tickers = _build_delisting_disclosure_index(
        bundle.disclosures_df, bundle.dim_tickers_df
    )
    collapse_index = _build_earnings_cf_collapse_index(
        bundle.financials_df, collapse_threshold=earnings_collapse_threshold
    )

    candidate_cutoff_dates: list[date] = []
    for frame, col in (
        (features_df, "filing_date"),
        (bundle.financials_df, "filing_date"),
        (bundle.special_monitoring_df, "as_of_date"),
        (bundle.disclosures_df, "published_at"),
    ):
        if not frame.empty and col in frame.columns:
            parsed_dates = [d for d in (_to_date(v) for v in frame[col]) if d is not None]
            if parsed_dates:
                candidate_cutoff_dates.append(max(parsed_dates))

    resolved_cutoff = label_cutoff_date or (
        max(candidate_cutoff_dates) if candidate_cutoff_dates else datetime.now(tz=UTC).date()
    )
    horizon_delta = timedelta(days=horizon_days)

    records: list[dict[str, Any]] = []
    for raw_row in features_df.to_dict(orient="records"):
        row: dict[str, Any] = {str(k): v for k, v in raw_row.items()}
        tkr = normalize_idx_ticker(str(row.get("ticker", "")))
        f_dt = _to_date(row.get("filing_date"))
        if not tkr or f_dt is None:
            continue

        window_end = f_dt + horizon_delta
        event_dates: list[date] = []

        # Criterion 1: Negative IDX Notasi Khusus / FCA in [filing_date, filing_date + horizon]
        matched_notations: set[str] = set()
        fca_hit = False
        for ev_dt, neg_codes, _is_fca in monitoring_index.get(tkr, ()):
            if f_dt <= ev_dt <= window_end:
                fca_hit = True
                matched_notations.update(neg_codes)
                event_dates.append(ev_dt)

        # Criterion 2: Delisting / Bankruptcy / PKPU disclosure or inactive delisted ticker
        delisting_hit = False
        for pub_dt in delisting_index.get(tkr, ()):
            if f_dt <= pub_dt <= window_end:
                delisting_hit = True
                event_dates.append(pub_dt)
        if tkr in inactive_tickers:
            inact_dt = inactive_tickers[tkr]
            if inact_dt is None or (f_dt <= inact_dt <= window_end):
                delisting_hit = True
                if inact_dt is not None:
                    event_dates.append(inact_dt)

        # Criterion 3: Future filing strictly after filing_date with >50% YoY collapse & OCF < 0
        collapse_hit = False
        for col_dt in collapse_index.get(tkr, ()):
            if f_dt < col_dt <= window_end:
                collapse_hit = True
                event_dates.append(col_dt)

        reasons: list[str] = []
        if fca_hit:
            reasons.append("FCA_NOTATION")
        if delisting_hit:
            reasons.append("DELISTING_NOTICE")
        if collapse_hit:
            reasons.append("EARNINGS_CF_COLLAPSE")

        label_distress = int(fca_hit or delisting_hit or collapse_hit)
        first_event = min(event_dates) if event_dates else None
        is_mature = bool(label_distress == 1 or window_end <= resolved_cutoff)

        # Drop target-adjacent `is_fca_monitoring` from training frame to guarantee zero leakage.
        row.pop("is_fca_monitoring", None)
        row["ticker"] = tkr
        row["filing_date"] = pd.Timestamp(f_dt)
        row["horizon_days"] = horizon_days
        row["label_cutoff_date"] = pd.Timestamp(resolved_cutoff)
        row["label_distress"] = label_distress
        row["label_fca_notation"] = int(fca_hit)
        row["label_delisting_notice"] = int(delisting_hit)
        row["label_earnings_cf_collapse"] = int(collapse_hit)
        row["label_reasons"] = "|".join(reasons) if reasons else "NONE"
        row["label_notations"] = ",".join(sorted(matched_notations))
        row["first_event_date"] = pd.Timestamp(first_event) if first_event is not None else pd.NaT
        row["is_label_mature"] = is_mature
        records.append(row)

    labeled_df = (
        pd.DataFrame(records)
        .sort_values(by=["filing_date", "ticker", "fiscal_year", "fiscal_quarter"])
        .reset_index(drop=True)
    )

    if validate_contract and not labeled_df.empty:
        labeled_df = TrainingDatasetSchema.validate(labeled_df, lazy=True)

    rows_total = len(labeled_df)
    pos_total = int(labeled_df["label_distress"].sum()) if rows_total else 0
    pos_fca = int(labeled_df["label_fca_notation"].sum()) if rows_total else 0
    pos_delist = int(labeled_df["label_delisting_notice"].sum()) if rows_total else 0
    pos_col = int(labeled_df["label_earnings_cf_collapse"].sum()) if rows_total else 0
    rows_mature = int(labeled_df["is_label_mature"].sum()) if rows_total else 0

    min_fdt = _to_date(labeled_df["filing_date"].min()) if rows_total else None
    max_fdt = _to_date(labeled_df["filing_date"].max()) if rows_total else None
    watermark = compute_dataset_watermark(labeled_df)

    summary = LabelDatasetSummary(
        rows_total=rows_total,
        rows_mature=rows_mature,
        positives_total=pos_total,
        positives_fca=pos_fca,
        positives_delisting=pos_delist,
        positives_earnings_cf=pos_col,
        positive_rate=round(pos_total / rows_total, 6) if rows_total else 0.0,
        min_filing_date=min_fdt.isoformat() if min_fdt else None,
        max_filing_date=max_fdt.isoformat() if max_fdt else None,
        label_cutoff_date=resolved_cutoff.isoformat(),
        horizon_days=horizon_days,
        dataset_sha256=watermark,
    )
    logger.info(
        "ml_labels.dataset_built",
        rows_total=summary.rows_total,
        rows_mature=summary.rows_mature,
        positives_total=summary.positives_total,
        positives_fca=summary.positives_fca,
        positives_delisting=summary.positives_delisting,
        positives_earnings_cf=summary.positives_earnings_cf,
        positive_rate=summary.positive_rate,
        min_filing_date=summary.min_filing_date,
        max_filing_date=summary.max_filing_date,
        horizon_days=summary.horizon_days,
        dataset_sha256=summary.dataset_sha256[:12],
    )
    return labeled_df, summary


def build_time_based_splits(
    labeled_df: pd.DataFrame,
    *,
    train_frac: float = 0.60,
    val_frac: float = 0.20,
) -> TimeSplitResult:
    """Split ``labeled_df`` strictly chronologically by distinct ``filing_date``.

    Guarantees zero temporal overlap: ``max(train.filing_date) < min(val.filing_date)``
    and ``max(val.filing_date) < min(test.filing_date)``.
    """
    if labeled_df.empty:
        raise ValueError("Cannot build time-based splits from an empty dataset")
    if not (0.0 < train_frac < 1.0) or not (0.0 < val_frac < 1.0) or (train_frac + val_frac >= 1.0):
        raise ValueError(
            f"Invalid split fractions: train_frac={train_frac}, val_frac={val_frac} (must sum < 1)"
        )

    work = labeled_df.copy()
    work["_fdt"] = pd.to_datetime(work["filing_date"]).dt.date
    unique_dates = sorted(work["_fdt"].dropna().unique().tolist())
    if len(unique_dates) < 3:
        raise ValueError(
            f"Need at least 3 distinct filing_date periods for train/val/test split; "
            f"found {len(unique_dates)}"
        )

    n_dates = len(unique_dates)
    train_end_idx = max(1, min(n_dates - 2, round(n_dates * train_frac)))
    val_end_idx = max(train_end_idx + 1, min(n_dates - 1, round(n_dates * (train_frac + val_frac))))

    train_dates = set(unique_dates[:train_end_idx])
    val_dates = set(unique_dates[train_end_idx:val_end_idx])
    test_dates = set(unique_dates[val_end_idx:])

    train_df = work[work["_fdt"].isin(train_dates)].drop(columns=["_fdt"]).reset_index(drop=True)
    val_df = work[work["_fdt"].isin(val_dates)].drop(columns=["_fdt"]).reset_index(drop=True)
    test_df = work[work["_fdt"].isin(test_dates)].drop(columns=["_fdt"]).reset_index(drop=True)

    return TimeSplitResult(train_df=train_df, val_df=val_df, test_df=test_df)


def generate_time_cv_folds(
    labeled_df: pd.DataFrame,
    *,
    n_splits: int = 3,
    min_train_periods: int = 2,
) -> list[TimeCVFold]:
    """Generate expanding-window time-series CV folds grouped by distinct ``filing_date``.

    Guarantees ``fold.train_max_date < fold.val_min_date`` on every fold.
    """
    if labeled_df.empty:
        raise ValueError("Cannot generate CV folds from an empty dataset")
    if n_splits < 1:
        raise ValueError(f"n_splits must be >= 1, got {n_splits}")

    work = labeled_df.copy()
    work["_fdt"] = pd.to_datetime(work["filing_date"]).dt.date
    unique_dates: list[date] = sorted(work["_fdt"].dropna().unique().tolist())

    if len(unique_dates) < min_train_periods + n_splits:
        raise ValueError(
            f"Insufficient distinct filing_date periods ({len(unique_dates)}) for "
            f"n_splits={n_splits} and min_train_periods={min_train_periods}"
        )

    remaining = len(unique_dates) - min_train_periods
    val_block = max(1, remaining // n_splits)
    folds: list[TimeCVFold] = []

    for idx in range(n_splits):
        train_end = min_train_periods + idx * val_block
        val_end = (
            len(unique_dates)
            if idx == n_splits - 1
            else min(len(unique_dates), train_end + val_block)
        )
        if train_end >= len(unique_dates) or train_end >= val_end:
            break
        tr_dates = set(unique_dates[:train_end])
        va_dates = set(unique_dates[train_end:val_end])
        tr_df = work[work["_fdt"].isin(tr_dates)].drop(columns=["_fdt"]).reset_index(drop=True)
        va_df = work[work["_fdt"].isin(va_dates)].drop(columns=["_fdt"]).reset_index(drop=True)
        folds.append(
            TimeCVFold(
                fold_index=idx,
                train_df=tr_df,
                val_df=va_df,
                train_max_date=max(tr_dates),
                val_min_date=min(va_dates),
                val_max_date=max(va_dates),
            )
        )

    return folds


class DuckDBLabelSourceReader:
    """Loads Gold, Silver, and Bronze tables from a local ``dbt-duckdb`` catalog file."""

    def __init__(self, duckdb_path: Path) -> None:
        self._duckdb_path = duckdb_path

    def load_label_inputs(self) -> LabelInputBundle:
        if not self._duckdb_path.exists():
            raise FileNotFoundError(f"DuckDB catalog file not found: {self._duckdb_path}")

        with duckdb.connect(str(self._duckdb_path), read_only=False) as con:
            features_df = con.execute(
                "SELECT * FROM feat_distress_anomaly ORDER BY filing_date, ticker"
            ).df()
            financials_df = con.execute(
                "SELECT ticker, fiscal_year, fiscal_quarter, filing_date, "
                "net_income_idr, operating_cf_idr "
                "FROM fct_quarterly_financials "
                "ORDER BY ticker, fiscal_year, fiscal_quarter"
            ).df()
            monitoring_df = con.execute(
                "SELECT ticker, as_of_date, listing_board, "
                "special_notations_raw AS special_notations, is_fca_monitoring "
                "FROM stg_idx_special_monitoring "
                "ORDER BY ticker, as_of_date"
            ).df()
            disclosures_df = con.execute(
                "SELECT disclosure_id, ticker, published_at, title, category "
                "FROM stg_idx_disclosures "
                "ORDER BY ticker, published_at"
            ).df()
            dim_tickers_df = con.execute(
                "SELECT ticker, is_active, as_of_date, updated_at FROM dim_tickers ORDER BY ticker"
            ).df()

        return LabelInputBundle(
            features_df=features_df,
            financials_df=financials_df,
            special_monitoring_df=monitoring_df,
            disclosures_df=disclosures_df,
            dim_tickers_df=dim_tickers_df,
        )


class S3LabelSourceReader:
    """Loads Gold/Silver/Bronze Parquet partitions from Backblaze B2 / Cloudflare R2 / MinIO."""

    def __init__(
        self,
        settings: R2StorageSettings | None = None,
        s3_client: S3ReadWriteListProtocol | None = None,
    ) -> None:
        self._settings = settings or R2StorageSettings()
        self._s3_client = s3_client

    def _get_client(self) -> S3ReadWriteListProtocol:
        if self._s3_client is None:
            boto_cfg = BotoConfig(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                retries={"max_attempts": 3, "mode": "standard"},
            )
            client: S3ReadWriteListProtocol = boto3.client(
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
        return sorted(
            str(item["Key"])
            for item in contents
            if isinstance(item, dict) and str(item.get("Key", "")).endswith(".parquet")
        )

    def _read_prefix(self, prefix: str, *, required: bool) -> pd.DataFrame:
        keys = self._list_parquet_keys(prefix)
        if not keys:
            if required:
                raise FileNotFoundError(
                    f"No Parquet partitions found at s3://{self._settings.r2_bucket}/{prefix}"
                )
            return pd.DataFrame()
        return pd.concat([self._read_parquet_key(k) for k in keys], ignore_index=True)

    def load_label_inputs(self) -> LabelInputBundle:
        features_df = self._read_prefix("gold/feat_distress_anomaly/", required=True)
        financials_df = self._read_prefix("silver/fct_quarterly_financials/", required=True)
        monitoring_df = self._read_prefix("bronze/idx_special_monitoring/", required=False)
        disclosures_df = self._read_prefix("bronze/idx_disclosures_raw/", required=False)
        dim_keys = self._list_parquet_keys("silver/dim_tickers/")
        dim_tickers_df = self._read_parquet_key(dim_keys[-1]) if dim_keys else pd.DataFrame()

        return LabelInputBundle(
            features_df=features_df,
            financials_df=financials_df,
            special_monitoring_df=monitoring_df,
            disclosures_df=disclosures_df,
            dim_tickers_df=dim_tickers_df,
        )


class TrainingDatasetWriter:
    """Idempotent Parquet writer for Gold training datasets (local disk or S3/B2/R2)."""

    def __init__(
        self,
        settings: R2StorageSettings | None = None,
        s3_client: S3ReadWriteListProtocol | None = None,
    ) -> None:
        self._settings = settings or R2StorageSettings()
        self._s3_client = s3_client

    def _get_client(self) -> S3ReadWriteListProtocol:
        if self._s3_client is None:
            boto_cfg = BotoConfig(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                retries={"max_attempts": 3, "mode": "standard"},
            )
            client: S3ReadWriteListProtocol = boto3.client(
                "s3",
                endpoint_url=self._settings.r2_endpoint_url,
                aws_access_key_id=self._settings.r2_access_key_id,
                aws_secret_access_key=self._settings.r2_secret_access_key,
                region_name=self._settings.r2_region,
                config=boto_cfg,
            )
            self._s3_client = client
        return self._s3_client

    def write_local(self, df: pd.DataFrame, path: Path) -> str:
        """Write labeled training dataset to a local Snappy-compressed Parquet file."""
        path.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(path, index=False, engine="pyarrow", compression="snappy")
        logger.info("ml_labels.written_local", path=str(path), rows=len(df))
        return str(path)

    def write_s3(self, df: pd.DataFrame, *, as_of_date: date) -> tuple[str, str]:
        """Upload dated + latest training Parquet objects to S3/B2/R2 Lakehouse."""
        buf = io.BytesIO()
        df.to_parquet(buf, index=False, engine="pyarrow", compression="snappy")
        payload = buf.getvalue()

        dated_key = f"gold/train_distress_dataset/as_of={as_of_date.isoformat()}/dataset.parquet"
        latest_key = "gold/train_distress_dataset/latest.parquet"
        client = self._get_client()
        for key in (dated_key, latest_key):
            client.put_object(
                Bucket=self._settings.r2_bucket,
                Key=key,
                Body=payload,
                ContentType="application/vnd.apache.parquet",
            )
        uri = f"s3://{self._settings.r2_bucket}/{dated_key}"
        logger.info(
            "ml_labels.written_s3",
            bucket=self._settings.r2_bucket,
            dated_key=dated_key,
            latest_key=latest_key,
            rows=len(df),
            bytes_written=len(payload),
        )
        return dated_key, uri


def resolve_duckdb_path(
    settings: LabelBuilderSettings,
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
    candidates.extend([Path("pipelines/dbt") / default_name, Path(default_name)])
    for candidate in candidates:
        if candidate.exists():
            return candidate
    return None


def build_label_source_reader(
    settings: LabelBuilderSettings,
    *,
    env_mode: Literal["local", "prod"],
    source_mode: Literal["auto", "duckdb", "s3"] = "auto",
) -> LabelSourceReaderProtocol:
    """Resolve DuckDB or S3 Parquet source reader for historical label inputs."""
    if source_mode == "s3":
        return S3LabelSourceReader(settings=settings.to_r2_storage_settings())

    duckdb_file = resolve_duckdb_path(settings, env_mode)
    if source_mode == "duckdb":
        resolved = duckdb_file or (Path("pipelines/dbt") / f"arthala_{env_mode}.duckdb")
        return DuckDBLabelSourceReader(resolved)

    if duckdb_file is not None:
        return DuckDBLabelSourceReader(duckdb_file)
    return S3LabelSourceReader(settings=settings.to_r2_storage_settings())


def load_label_builder_settings(env_mode: Literal["local", "prod"]) -> LabelBuilderSettings:
    """Load settings for ``local`` (``.env``) or ``prod`` (``.env.local`` + ``.env.prod``)."""
    if env_mode == "prod":
        overrides: dict[str, Any] = {}
        for candidate in (Path(".env.local"), Path(".env.prod")):
            if candidate.exists():
                for key, val in dotenv_values(candidate).items():
                    if val is not None and val != "":
                        overrides[key] = val
        if overrides:
            return LabelBuilderSettings.model_validate(overrides)
    return LabelBuilderSettings()


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for ``python -m pipelines.ml.labels``."""
    parser = argparse.ArgumentParser(
        description="Build causal ground-truth financial distress training dataset."
    )
    parser.add_argument(
        "--env",
        choices=("local", "prod"),
        default="local",
        help="Target environment ('local' enforces localhost S3 safety guardrails).",
    )
    parser.add_argument(
        "--source",
        choices=("auto", "duckdb", "s3"),
        default="auto",
        help="Input source ('auto' prefers local dbt DuckDB catalog, else S3 Parquet).",
    )
    parser.add_argument(
        "--horizon-days",
        type=int,
        default=DEFAULT_HORIZON_DAYS,
        help="Forward label observation window in calendar days (default: 365).",
    )
    parser.add_argument(
        "--output",
        default="",
        help="Optional local Parquet output path (if omitted in S3 mode, uploads to Lakehouse S3).",
    )
    parser.add_argument(
        "--upload-s3",
        action="store_true",
        help="Upload labeled dataset to S3/B2/R2 under gold/train_distress_dataset/.",
    )
    args = parser.parse_args(argv)

    env_mode: Literal["local", "prod"] = args.env
    source_mode: Literal["auto", "duckdb", "s3"] = args.source
    settings = load_label_builder_settings(env_mode)
    if env_mode == "local":
        assert_local_r2_endpoint(settings.r2_endpoint_url)

    reader = build_label_source_reader(settings, env_mode=env_mode, source_mode=source_mode)
    bundle = reader.load_label_inputs()
    labeled_df, summary = build_labeled_training_dataset(
        bundle,
        horizon_days=int(args.horizon_days),
    )

    writer = TrainingDatasetWriter(settings=settings.to_r2_storage_settings())
    if str(args.output).strip():
        writer.write_local(labeled_df, Path(str(args.output).strip()))
    elif args.upload_s3 or env_mode == "prod":
        writer.write_s3(labeled_df, as_of_date=date.fromisoformat(summary.label_cutoff_date))
    else:
        default_out = Path("data/train_distress_dataset.parquet")
        writer.write_local(labeled_df, default_out)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
