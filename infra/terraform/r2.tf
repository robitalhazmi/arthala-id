# =============================================================================
# Arthala ID — Cloudflare R2 Medallion Lakehouse Bucket
#
# Logical Hive-partitioned Parquet & MLOps layout (docs/Implementation_Plan.md §5.2):
#   - bronze/{idx_ohlcv,idx_financials_raw,idx_disclosures_raw,idx_dividends_raw}/dt=YYYY-MM-DD/
#   - quarantine/{source}/dt=YYYY-MM-DD/run_{run_id}_errors.parquet   (Pandera DLQ)
#   - silver/{dim_tickers,fct_daily_prices,fct_quarterly_financials,fct_corporate_actions}/
#   - gold/{feat_distress_anomaly,mart_screener_snapshot,labels_distress_v1,predictions}/
#   - mlflow-artifacts/bundles/arthala-distress-lgbm/production/model_bundle.joblib
#   - monitoring/evidently/dt=YYYY-MM-DD/drift_report.{html,json}
# =============================================================================

resource "cloudflare_r2_bucket" "lakehouse" {
  account_id = var.cloudflare_account_id
  name       = var.r2_bucket_name
  location   = var.r2_location
}
