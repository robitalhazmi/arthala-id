-- Singular test (AGENTS.md §5.3 Zero Data Leakage):
-- Gold v1.5 dividend safety features must never pull financial statements from a future
-- fiscal year (`matched_financial_fiscal_year > fiscal_year`) or prior dividend references
-- from the same or future fiscal years (`prior_fiscal_year >= fiscal_year`).
select
    dividend_feature_key,
    ticker,
    fiscal_year,
    matched_financial_fiscal_year,
    prior_fiscal_year
from {{ ref('feat_dividend_safety') }}
where matched_financial_fiscal_year > fiscal_year
   or (prior_fiscal_year is not null and prior_fiscal_year >= fiscal_year)
