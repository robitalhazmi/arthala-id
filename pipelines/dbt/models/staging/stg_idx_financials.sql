with raw_source as (
    select *
    from {{ read_bronze_source('bronze/idx_financials_raw/*/*/*.parquet', 'bronze_idx_financials_raw.csv', true) }}
),

typed as (
    select
        upper(trim(cast(ticker as varchar))) as ticker,
        cast(fiscal_year as integer) as fiscal_year,
        cast(replace(upper(trim(cast(fiscal_quarter as varchar))), 'Q', '') as integer) as fiscal_quarter,
        cast(filing_date as date) as filing_date,
        cast(revenue_idr as double) as revenue_idr,
        cast(net_income_idr as double) as net_income_idr,
        cast(operating_cf_idr as double) as operating_cf_idr,
        cast(total_assets_idr as double) as total_assets_idr,
        cast(total_liabilities_idr as double) as total_liabilities_idr,
        cast(total_equity_idr as double) as total_equity_idr,
        try_cast(short_term_debt_idr as double) as short_term_debt_idr,
        try_cast(cash_and_equivalents_idr as double) as cash_and_equivalents_idr,
        try_cast(retained_earnings_idr as double) as retained_earnings_idr,
        try_cast(ebit_idr as double) as ebit_idr,
        try_cast(working_capital_idr as double) as working_capital_idr,
        try_cast(eps as double) as eps,
        coalesce(nullif(upper(trim(cast(currency as varchar))), ''), 'IDR') as currency,
        coalesce(nullif(trim(cast(filing_hash as varchar)), ''), md5(cast(ticker as varchar) || '_' || cast(fiscal_year as varchar) || '_' || cast(fiscal_quarter as varchar))) as filing_hash
    from raw_source
)

select *
from typed
where ticker is not null
  and fiscal_year is not null
  and fiscal_quarter in (1, 2, 3, 4)
  and filing_date is not null
  -- Guard against premature filings dated before the fiscal quarter closes
  -- (e.g. a stale synthetic 2026-Q4 row dated 2026-12-28 before FY2026 ends on 2026-12-31).
  and filing_date >= cast(make_date(fiscal_year, fiscal_quarter * 3, 1) + interval 1 month as date)
