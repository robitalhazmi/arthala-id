"""Multi-source IDX/yfinance ingestion, Pandera contracts, R2 quarantine and Neon sync."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pipelines.ingestion.cloud_bootstrap import (
        CloudProvisionSettings,
        ServiceCheckResult,
        run_all_checks,
    )
    from pipelines.ingestion.contracts import (
        INGESTION_QUARANTINE_ROWS_TOTAL,
        ContractValidationResult,
        CorporateActionSchema,
        DisclosureSchema,
        FinancialReportSchema,
        PriceSchema,
        QuarantineWriter,
        R2StorageSettings,
        SpecialMonitoringSchema,
        validate_and_quarantine,
    )
    from pipelines.ingestion.idx_collector import (
        BotChallengeError,
        IdxCollector,
        classify_disclosure_category,
        compute_filing_hash,
    )
    from pipelines.ingestion.market_collector import (
        DEFAULT_IDX_TICKERS,
        MarketCollector,
        chunk_tickers,
        normalize_idx_ticker,
        to_yahoo_symbol,
    )
    from pipelines.ingestion.runner import (
        BronzeParquetWriter,
        IngestionRunner,
        IngestionSettings,
        PostgresPipelineRunStore,
        SourceIngestionSummary,
        assert_local_endpoints,
    )
    from pipelines.ingestion.sync_neon import (
        NEON_SYNC_ROWS_UPSERTED_TOTAL,
        DuckDBCatalogSourceReader,
        NeonSyncRunner,
        NeonSyncSettings,
        NeonSyncSummary,
        PostgresNeonBatchWriter,
        S3ParquetSourceReader,
        assert_local_postgres_url,
    )

_LAZY_EXPORTS: dict[str, str] = {
    "CloudProvisionSettings": "pipelines.ingestion.cloud_bootstrap",
    "ServiceCheckResult": "pipelines.ingestion.cloud_bootstrap",
    "run_all_checks": "pipelines.ingestion.cloud_bootstrap",
    "INGESTION_QUARANTINE_ROWS_TOTAL": "pipelines.ingestion.contracts",
    "ContractValidationResult": "pipelines.ingestion.contracts",
    "CorporateActionSchema": "pipelines.ingestion.contracts",
    "DisclosureSchema": "pipelines.ingestion.contracts",
    "FinancialReportSchema": "pipelines.ingestion.contracts",
    "PriceSchema": "pipelines.ingestion.contracts",
    "QuarantineWriter": "pipelines.ingestion.contracts",
    "R2StorageSettings": "pipelines.ingestion.contracts",
    "SpecialMonitoringSchema": "pipelines.ingestion.contracts",
    "validate_and_quarantine": "pipelines.ingestion.contracts",
    "BotChallengeError": "pipelines.ingestion.idx_collector",
    "IdxCollector": "pipelines.ingestion.idx_collector",
    "classify_disclosure_category": "pipelines.ingestion.idx_collector",
    "compute_filing_hash": "pipelines.ingestion.idx_collector",
    "DEFAULT_IDX_TICKERS": "pipelines.ingestion.market_collector",
    "MarketCollector": "pipelines.ingestion.market_collector",
    "chunk_tickers": "pipelines.ingestion.market_collector",
    "normalize_idx_ticker": "pipelines.ingestion.market_collector",
    "to_yahoo_symbol": "pipelines.ingestion.market_collector",
    "BronzeParquetWriter": "pipelines.ingestion.runner",
    "IngestionRunner": "pipelines.ingestion.runner",
    "IngestionSettings": "pipelines.ingestion.runner",
    "PostgresPipelineRunStore": "pipelines.ingestion.runner",
    "SourceIngestionSummary": "pipelines.ingestion.runner",
    "assert_local_endpoints": "pipelines.ingestion.runner",
    "NEON_SYNC_ROWS_UPSERTED_TOTAL": "pipelines.ingestion.sync_neon",
    "DuckDBCatalogSourceReader": "pipelines.ingestion.sync_neon",
    "NeonSyncRunner": "pipelines.ingestion.sync_neon",
    "NeonSyncSettings": "pipelines.ingestion.sync_neon",
    "NeonSyncSummary": "pipelines.ingestion.sync_neon",
    "PostgresNeonBatchWriter": "pipelines.ingestion.sync_neon",
    "S3ParquetSourceReader": "pipelines.ingestion.sync_neon",
    "assert_local_postgres_url": "pipelines.ingestion.sync_neon",
}

__all__ = [
    "DEFAULT_IDX_TICKERS",
    "INGESTION_QUARANTINE_ROWS_TOTAL",
    "NEON_SYNC_ROWS_UPSERTED_TOTAL",
    "BotChallengeError",
    "BronzeParquetWriter",
    "CloudProvisionSettings",
    "ContractValidationResult",
    "CorporateActionSchema",
    "DisclosureSchema",
    "DuckDBCatalogSourceReader",
    "FinancialReportSchema",
    "IdxCollector",
    "IngestionRunner",
    "IngestionSettings",
    "MarketCollector",
    "NeonSyncRunner",
    "NeonSyncSettings",
    "NeonSyncSummary",
    "PostgresNeonBatchWriter",
    "PostgresPipelineRunStore",
    "PriceSchema",
    "QuarantineWriter",
    "R2StorageSettings",
    "S3ParquetSourceReader",
    "ServiceCheckResult",
    "SourceIngestionSummary",
    "SpecialMonitoringSchema",
    "assert_local_endpoints",
    "assert_local_postgres_url",
    "chunk_tickers",
    "classify_disclosure_category",
    "compute_filing_hash",
    "normalize_idx_ticker",
    "run_all_checks",
    "to_yahoo_symbol",
    "validate_and_quarantine",
]


def __getattr__(name: str) -> Any:
    """Lazily resolve package re-exports so ``python -m`` never double-imports CLI modules."""
    module_name = _LAZY_EXPORTS.get(name)
    if module_name is None:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    value = getattr(importlib.import_module(module_name), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    """Expose lazy re-exports to ``dir()`` and interactive tooling."""
    return sorted({*globals(), *__all__})
