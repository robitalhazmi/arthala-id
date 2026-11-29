-- Singular test (AGENTS.md §5.3 Zero Data Leakage):
-- Feature rows must never incorporate market prices or prior-year filings dated after `filing_date`.
select
    feature_key,
    ticker,
    filing_date,
    price_trade_date,
    prior_year_filing_date
from {{ ref('feat_distress_anomaly') }}
where (price_trade_date is not null and price_trade_date > filing_date)
   or (prior_year_filing_date is not null and prior_year_filing_date > filing_date)
