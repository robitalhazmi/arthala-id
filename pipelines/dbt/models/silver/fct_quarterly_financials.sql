{{
    config(
        materialized='table',
        post_hook={"sql": "{{ export_lakehouse_parquet('silver/fct_quarterly_financials', 'fiscal_year') }}", "transaction": false}
    )
}}

with deduplicated as (
    select
        *,
        case
            when currency = 'USD' then {{ var('usd_idr_fx_rate', 15800.0) }}
            else 1.0
        end as fx_mult,
        row_number() over (
            partition by ticker, fiscal_year, fiscal_quarter
            order by filing_date desc, filing_hash desc
        ) as rn
    from {{ ref('stg_idx_financials') }}
),

normalized as (
    select
        ticker || '_' || cast(fiscal_year as varchar) || '_Q' || cast(fiscal_quarter as varchar) as financial_key,
        ticker,
        fiscal_year,
        fiscal_quarter,
        filing_date,
        round(revenue_idr * fx_mult, 2) as revenue_idr,
        round(net_income_idr * fx_mult, 2) as net_income_idr,
        round(operating_cf_idr * fx_mult, 2) as operating_cf_idr,
        round(total_assets_idr * fx_mult, 2) as total_assets_idr,
        round(total_liabilities_idr * fx_mult, 2) as total_liabilities_idr,
        round(total_equity_idr * fx_mult, 2) as total_equity_idr,
        round(coalesce(short_term_debt_idr, 0.0) * fx_mult, 2) as short_term_debt_idr,
        round(coalesce(cash_and_equivalents_idr, 0.0) * fx_mult, 2) as cash_and_equivalents_idr,
        round(coalesce(retained_earnings_idr, 0.0) * fx_mult, 2) as retained_earnings_idr,
        round(coalesce(ebit_idr, net_income_idr) * fx_mult, 2) as ebit_idr,
        round(coalesce(working_capital_idr, 0.0) * fx_mult, 2) as working_capital_idr,
        case
            when eps is not null then round(eps * fx_mult, 4)
            else null
        end as eps,
        case
            when eps is not null and abs(eps * fx_mult) > 0.0001
            then abs((net_income_idr * fx_mult) / (eps * fx_mult))
            else null
        end as raw_implied_shares,
        'IDR' as currency,
        filing_hash
    from deduplicated
    where rn = 1
)

select
    financial_key,
    ticker,
    fiscal_year,
    fiscal_quarter,
    filing_date,
    revenue_idr,
    net_income_idr,
    operating_cf_idr,
    total_assets_idr,
    total_liabilities_idr,
    total_equity_idr,
    short_term_debt_idr,
    cash_and_equivalents_idr,
    retained_earnings_idr,
    ebit_idr,
    working_capital_idr,
    eps,
    coalesce(
        raw_implied_shares,
        max(raw_implied_shares) over (
            partition by ticker
            order by filing_date asc
            rows between unbounded preceding and current row
        ),
        {{ var('default_shares_fallback', 1000000000.0) }}
    ) as implied_shares,
    currency,
    filing_hash,
    current_timestamp as updated_at
from normalized
order by ticker, fiscal_year, fiscal_quarter
