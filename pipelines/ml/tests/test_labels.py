"""Offline unit & integration tests for ``pipelines/ml/labels.py`` (Task 2.1)."""

from __future__ import annotations

import io
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
from dbt.cli.main import dbtRunner

from pipelines.ingestion.contracts import R2StorageSettings
from pipelines.ml.labels import (
    MODEL_FEATURE_COLUMNS,
    DuckDBLabelSourceReader,
    LabelBuilderSettings,
    LabelInputBundle,
    S3LabelSourceReader,
    TrainingDatasetWriter,
    assert_local_r2_endpoint,
    build_label_source_reader,
    build_labeled_training_dataset,
    build_time_based_splits,
    extract_negative_notations,
    generate_time_cv_folds,
    is_delisting_or_distress_disclosure,
    main,
    parse_idx_notations,
)


class InMemoryS3Lakehouse:
    """In-memory S3 mock implementing list, get, and put for Parquet round-trip tests."""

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

    def put_object(
        self,
        *,
        Bucket: str,  # noqa: N803
        Key: str,  # noqa: N803
        Body: bytes,  # noqa: N803
        ContentType: str = "application/octet-stream",  # noqa: N803
    ) -> dict[str, str]:
        self.objects[(Bucket, Key)] = Body
        return {"ContentType": ContentType}


def _make_feature_row(
    ticker: str,
    fy: int,
    fq: int,
    filing_date: str,
    *,
    is_bank: bool = False,
    is_fca: bool = False,
    altman_z: float = 5.2,
    beneish_m: float = -2.4,
    accruals: float = -0.02,
    st_debt_pressure: float = 0.35,
) -> dict[str, Any]:
    return {
        "feature_key": f"{ticker}_{fy}_Q{fq}",
        "ticker": ticker,
        "sector": "Financials" if is_bank else "Industrials",
        "sub_sector": "Banks" if is_bank else "Construction",
        "is_banking_sector": is_bank,
        "is_fca_monitoring": is_fca,
        "fiscal_year": fy,
        "fiscal_quarter": fq,
        "filing_date": filing_date,
        "as_of_date": filing_date,
        "annualized_eps": 250.0,
        "per_ttm": 14.5,
        "pbv": 2.1,
        "roe_pct": 18.0,
        "der": 0.9,
        "leverage_assets_ratio": 0.47,
        "equity_to_assets_ratio": 0.53,
        "rev_growth_yoy_pct": 8.0,
        "net_inc_growth_yoy_pct": 9.5,
        "dividend_yield_pct": 4.2,
        "dividend_streak_3y": 3,
        "accruals_ratio": accruals,
        "altman_z_score": altman_z,
        "beneish_m_score": beneish_m,
        "short_term_debt_pressure": st_debt_pressure,
        "altman_z_sector_pct": 75.0,
        "roe_sector_pct": 70.0,
        "der_sector_pct": 40.0,
        "accruals_sector_pct": 30.0,
        "beneish_m_sector_pct": 25.0,
    }


def test_notation_parsing_and_delisting_classifier() -> None:
    """Verify IDX special notation parsing, neutral MVS exclusion, and bilingual keywords."""
    assert parse_idx_notations('["E", "L", "X"]') == ("E", "L", "X")
    assert parse_idx_notations(["i", "n", "e"]) == ("E", "I", "N")
    assert parse_idx_notations("B, M") == ("B", "M")
    assert parse_idx_notations("[]") == ()
    assert parse_idx_notations(None) == ()
    assert parse_idx_notations(float("nan")) == ()

    # Governance-only MVS notations (I, K, N) must NOT be treated as financial distress.
    assert extract_negative_notations(("I", "K", "N")) == ()
    assert extract_negative_notations(("I", "E", "X", "M")) == ("E", "M", "X")

    assert is_delisting_or_distress_disclosure("Pengumuman Potensi Forced Delisting Efek WSKT")
    assert is_delisting_or_distress_disclosure(
        "Informasi Permohonan PKPU dan Restrukturisasi Utang"
    )
    assert is_delisting_or_distress_disclosure("Notice of Bankruptcy Petition Filing")
    assert is_delisting_or_distress_disclosure("Penghentian Sementara Perdagangan Saham", "GENERAL")
    assert is_delisting_or_distress_disclosure("Routine update", "DELISTING")
    assert not is_delisting_or_distress_disclosure("Penyampaian Laporan Keuangan Interim Q3 BBCA")
    assert not is_delisting_or_distress_disclosure("Jadwal Pembagian Dividen Tunai Tahunan ASII")


def test_three_ground_truth_criteria_isolated_and_temporal_causality() -> None:
    """Verify each distress criterion independently plus causality, censoring, and zero leakage."""
    features_df = pd.DataFrame(
        [
            # 1. Healthy bank
            _make_feature_row("BBCA", 2025, 1, "2025-04-28", is_bank=True),
            # 2. Neutral MVS notation 'I' issuer -> must remain y=0
            _make_feature_row("GOTO", 2025, 1, "2025-04-28"),
            # 3. FCA / Notasi Khusus issuer (event on 2025-09-15; cured by 2026-07-29)
            _make_feature_row("FCAX", 2025, 1, "2025-04-28", is_fca=True, altman_z=1.2),
            _make_feature_row("FCAX", 2026, 2, "2026-07-29", is_fca=False, altman_z=3.8),
            # 4. Delisting notice on 2025-08-10 (outside 2024 Q1 horizon; inside 2025 Q1)
            _make_feature_row("DLST", 2024, 1, "2024-04-28", altman_z=1.5),
            _make_feature_row("DLST", 2025, 1, "2025-04-28", altman_z=1.1),
            # 5. Severe >50% earnings collapse + negative OCF in future filing 2025-07-29
            _make_feature_row("CLPS", 2025, 1, "2025-04-28", accruals=0.22),
            # 6. Deepening negative loss (>50% worse) + negative OCF in future filing 2025-07-29
            _make_feature_row("LOSS", 2025, 1, "2025-04-28", accruals=0.18),
            # 7. >50% earnings drop BUT positive OCF -> must NOT trigger collapse label (y=0)
            _make_feature_row("CASH", 2025, 1, "2025-04-28", accruals=-0.10),
        ]
    )

    financials_df = pd.DataFrame(
        [
            # CLPS: +100B -> +20B (-80% YoY) with OCF = -45B (< 0) -> triggers collapse
            {
                "ticker": "CLPS",
                "fiscal_year": 2024,
                "fiscal_quarter": 2,
                "filing_date": "2024-07-29",
                "net_income_idr": 100_000.0,
                "operating_cf_idr": 90_000.0,
            },
            {
                "ticker": "CLPS",
                "fiscal_year": 2025,
                "fiscal_quarter": 2,
                "filing_date": "2025-07-29",
                "net_income_idr": 20_000.0,
                "operating_cf_idr": -45_000.0,
            },
            # LOSS: -100B -> -180B (+80% deeper loss) with OCF = -60B (< 0) -> triggers collapse
            {
                "ticker": "LOSS",
                "fiscal_year": 2024,
                "fiscal_quarter": 2,
                "filing_date": "2024-07-29",
                "net_income_idr": -100_000.0,
                "operating_cf_idr": -20_000.0,
            },
            {
                "ticker": "LOSS",
                "fiscal_year": 2025,
                "fiscal_quarter": 2,
                "filing_date": "2025-07-29",
                "net_income_idr": -180_000.0,
                "operating_cf_idr": -60_000.0,
            },
            # CASH: +100B -> +30B (-70% YoY) BUT OCF = +120B (> 0) -> must stay y=0
            {
                "ticker": "CASH",
                "fiscal_year": 2024,
                "fiscal_quarter": 2,
                "filing_date": "2024-07-29",
                "net_income_idr": 100_000.0,
                "operating_cf_idr": 110_000.0,
            },
            {
                "ticker": "CASH",
                "fiscal_year": 2025,
                "fiscal_quarter": 2,
                "filing_date": "2025-07-29",
                "net_income_idr": 30_000.0,
                "operating_cf_idr": 120_000.0,
            },
        ]
    )

    monitoring_df = pd.DataFrame(
        [
            {
                "ticker": "GOTO",
                "as_of_date": "2025-06-15",
                "listing_board": "Main",
                "special_notations": '["I"]',
                "is_fca_monitoring": False,
            },
            {
                "ticker": "FCAX",
                "as_of_date": "2025-09-15",
                "listing_board": "Watchlist",
                "special_notations": '["E", "L", "X"]',
                "is_fca_monitoring": True,
            },
        ]
    )

    disclosures_df = pd.DataFrame(
        [
            {
                "disclosure_id": "IDX-DELIST-01",
                "ticker": "DLST",
                "published_at": "2025-08-10T16:30:00+07:00",
                "title": "Pengumuman Potensi Forced Delisting Saham DLST",
                "category": "GENERAL",
            },
            {
                "disclosure_id": "IDX-BBCA-01",
                "ticker": "BBCA",
                "published_at": "2025-07-29T16:30:00+07:00",
                "title": "Penyampaian Laporan Keuangan Interim BBCA",
                "category": "FINANCIAL_STATEMENT",
            },
        ]
    )

    dim_tickers_df = pd.DataFrame(
        [
            {"ticker": "BBCA", "is_active": True, "as_of_date": "2026-10-01"},
            {"ticker": "DLST", "is_active": False, "as_of_date": "2025-08-10"},
        ]
    )

    bundle = LabelInputBundle(
        features_df=features_df,
        financials_df=financials_df,
        special_monitoring_df=monitoring_df,
        disclosures_df=disclosures_df,
        dim_tickers_df=dim_tickers_df,
    )

    cutoff = date(2026, 8, 1)
    labeled_df, summary = build_labeled_training_dataset(
        bundle,
        horizon_days=365,
        label_cutoff_date=cutoff,
    )

    # Zero target leakage: `is_fca_monitoring` stripped; all MODEL_FEATURE_COLUMNS intact
    assert "is_fca_monitoring" not in labeled_df.columns
    for col in MODEL_FEATURE_COLUMNS:
        assert col in labeled_df.columns

    by_key = {str(r["feature_key"]): r for r in labeled_df.to_dict(orient="records")}

    # Healthy bank & MVS governance-only issuer remain negative and mature (>365d before cutoff)
    assert by_key["BBCA_2025_Q1"]["label_distress"] == 0
    assert by_key["BBCA_2025_Q1"]["is_label_mature"] is True
    assert by_key["GOTO_2025_Q1"]["label_distress"] == 0

    # FCA notation within forward window triggers y=1; later post-cure filing stays y=0 & immature
    assert by_key["FCAX_2025_Q1"]["label_distress"] == 1
    assert by_key["FCAX_2025_Q1"]["label_fca_notation"] == 1
    assert by_key["FCAX_2025_Q1"]["label_notations"] == "E,L,X"
    assert by_key["FCAX_2025_Q1"]["label_reasons"] == "FCA_NOTATION"
    assert by_key["FCAX_2026_Q2"]["label_distress"] == 0
    assert by_key["FCAX_2026_Q2"]["is_label_mature"] is False  # right-censored at 2026-08-01

    # Delisting outside 365-day window (2024-04-28 -> 2025-08-10 is 469 days) stays 0; 2025 Q1 is 1
    assert by_key["DLST_2024_Q1"]["label_distress"] == 0
    assert by_key["DLST_2025_Q1"]["label_distress"] == 1
    assert by_key["DLST_2025_Q1"]["label_delisting_notice"] == 1
    assert by_key["DLST_2025_Q1"]["label_reasons"] == "DELISTING_NOTICE"

    # Earnings + negative OCF collapse criteria
    assert by_key["CLPS_2025_Q1"]["label_distress"] == 1
    assert by_key["CLPS_2025_Q1"]["label_earnings_cf_collapse"] == 1
    assert by_key["LOSS_2025_Q1"]["label_distress"] == 1
    assert by_key["LOSS_2025_Q1"]["label_earnings_cf_collapse"] == 1
    # Positive OCF despite >50% net income drop stays y=0
    assert by_key["CASH_2025_Q1"]["label_distress"] == 0

    assert summary.rows_total == 9
    assert summary.positives_total == 4
    assert summary.positives_fca == 1
    assert summary.positives_delisting == 1
    assert summary.positives_earnings_cf == 2

    # Determinism check
    _, summary_again = build_labeled_training_dataset(
        bundle,
        horizon_days=365,
        label_cutoff_date=cutoff,
    )
    assert summary.dataset_sha256 == summary_again.dataset_sha256


def test_time_based_splits_and_expanding_cv_zero_leakage() -> None:
    """Verify strict chronological ordering with zero filing_date overlap across splits & folds."""
    rows = [
        _make_feature_row(tkr, fy, fq, f_dt)
        for fy, fq, f_dt in (
            (2024, 1, "2024-04-28"),
            (2024, 2, "2024-07-29"),
            (2024, 3, "2024-10-28"),
            (2024, 4, "2025-03-25"),
            (2025, 1, "2025-04-28"),
            (2025, 2, "2025-07-29"),
            (2025, 3, "2025-10-28"),
            (2025, 4, "2026-03-25"),
            (2026, 1, "2026-04-28"),
        )
        for tkr in ("BBCA", "WSKT")
    ]
    df = pd.DataFrame(rows)
    df["filing_date"] = pd.to_datetime(df["filing_date"])

    splits = build_time_based_splits(df, train_frac=0.55, val_frac=0.22)
    assert len(splits.train_df) + len(splits.val_df) + len(splits.test_df) == len(df)
    assert splits.train_df["filing_date"].max() < splits.val_df["filing_date"].min()
    assert splits.val_df["filing_date"].max() < splits.test_df["filing_date"].min()

    folds = generate_time_cv_folds(df, n_splits=3, min_train_periods=3)
    assert len(folds) == 3
    prev_train_len = 0
    for fold in folds:
        assert fold.train_max_date < fold.val_min_date
        assert len(fold.train_df) > prev_train_len
        prev_train_len = len(fold.train_df)

    with pytest.raises(ValueError, match="empty dataset"):
        build_time_based_splits(pd.DataFrame())
    with pytest.raises(ValueError, match="horizon_days"):
        build_labeled_training_dataset(
            LabelInputBundle(
                pd.DataFrame(),
                pd.DataFrame(),
                pd.DataFrame(),
                pd.DataFrame(),
                pd.DataFrame(),
            ),
            horizon_days=0,
        )


def test_end_to_end_dbt_duckdb_s3_roundtrip_and_cli(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Materialize dbt Gold/Silver -> build labels -> validate Pandera -> Parquet S3 & CLI."""
    duckdb_path = tmp_path / "arthala_ml_test.duckdb"
    monkeypatch.setenv("DBT_DUCKDB_PATH", str(duckdb_path))
    monkeypatch.setenv("DBT_SOURCE_MODE", "seeds")

    project_dir = str(Path("pipelines/dbt").resolve())
    run_res = dbtRunner().invoke(
        ["run", "--project-dir", project_dir, "--profiles-dir", project_dir, "--target", "ci"]
    )
    assert run_res.success, f"dbt run failed: {run_res.exception}"

    reader = DuckDBLabelSourceReader(duckdb_path)
    bundle = reader.load_label_inputs()
    labeled_df, summary = build_labeled_training_dataset(bundle, horizon_days=365)

    assert summary.rows_total == 88
    assert summary.positives_total >= 4  # WSKT 2025 Q4 + 2026 Q1-Q3 within 365d of 2026-11-28
    assert summary.positives_fca >= 4
    assert summary.positives_delisting >= 4

    healthy_pos = labeled_df[labeled_df["ticker"] != "WSKT"]["label_distress"].sum()
    assert int(healthy_pos) == 0

    wskt_q3 = labeled_df[labeled_df["feature_key"] == "WSKT_2026_Q3"].iloc[0]
    assert int(wskt_q3["label_distress"]) == 1
    assert wskt_q3["label_reasons"] == "FCA_NOTATION|DELISTING_NOTICE"
    assert wskt_q3["label_notations"] == "E,L,X"

    # S3 reader & writer round-trip
    s3 = InMemoryS3Lakehouse()
    bkt = "arthala-lakehouse"
    s3.put_df(bkt, "gold/feat_distress_anomaly/fiscal_year=2026/data.parquet", bundle.features_df)
    s3.put_df(
        bkt,
        "silver/fct_quarterly_financials/fiscal_year=2026/data.parquet",
        bundle.financials_df,
    )
    s3.put_df(
        bkt,
        "bronze/idx_special_monitoring/dt=2026-11-28/part-000.parquet",
        bundle.special_monitoring_df,
    )
    s3.put_df(
        bkt,
        "bronze/idx_disclosures_raw/dt=2026-11-28/part-000.parquet",
        bundle.disclosures_df,
    )
    s3.put_df(bkt, "silver/dim_tickers/latest.parquet", bundle.dim_tickers_df)

    s3_settings = R2StorageSettings(R2_BUCKET=bkt)
    s3_reader = S3LabelSourceReader(settings=s3_settings, s3_client=s3)
    s3_bundle = s3_reader.load_label_inputs()
    s3_labeled, s3_summary = build_labeled_training_dataset(s3_bundle, horizon_days=365)
    assert s3_summary.dataset_sha256 == summary.dataset_sha256

    writer = TrainingDatasetWriter(settings=s3_settings, s3_client=s3)
    dated_key, uri = writer.write_s3(s3_labeled, as_of_date=date(2026, 11, 28))
    assert dated_key == "gold/train_distress_dataset/as_of=2026-11-28/dataset.parquet"
    assert uri == f"s3://{bkt}/{dated_key}"
    assert (bkt, "gold/train_distress_dataset/latest.parquet") in s3.objects

    # Verify localhost guardrail & CLI entrypoint
    with pytest.raises(RuntimeError, match="Refusing to run '--env local'"):
        assert_local_r2_endpoint("https://s3.us-east-005.backblazeb2.com")

    empty_settings = LabelBuilderSettings(DBT_DUCKDB_PATH=str(tmp_path / "missing.duckdb"))
    assert isinstance(
        build_label_source_reader(empty_settings, env_mode="prod", source_mode="auto"),
        S3LabelSourceReader,
    )

    out_pq = tmp_path / "out" / "train_dataset.parquet"
    monkeypatch.setenv("R2_ENDPOINT_URL", "http://localhost:9000")
    exit_code = main(
        [
            "--env",
            "local",
            "--source",
            "duckdb",
            "--horizon-days",
            "365",
            "--output",
            str(out_pq),
        ]
    )
    assert exit_code == 0
    assert out_pq.exists()
    reloaded = pd.read_parquet(out_pq)
    assert len(reloaded) == 88
