{{
    config(
        materialized='table',
        post_hook={"sql": "{{ export_lakehouse_parquet('silver/fct_corporate_actions', 'year') }}", "transaction": false}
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
            partition by ticker, cum_date, action_type, coalesce(round(dividend_per_share, 4), -1.0)
            order by coalesce(payment_date, cum_date) desc
        ) as rn
    from {{ ref('stg_idx_dividends') }}
)

select
    ticker
        || '_' || strftime(cum_date, '%Y-%m-%d')
        || '_' || action_type
        || '_' || cast(coalesce(round(dividend_per_share * fx_mult, 4), 0.0) as varchar)
        as corporate_action_key,
    ticker,
    action_type,
    cast(extract(year from cum_date) as integer) as year,
    coalesce(fiscal_year, cast(extract(year from cum_date) as integer)) as fiscal_year,
    case
        when dividend_per_share is not null then round(dividend_per_share * fx_mult, 4)
        else null
    end as dividend_per_share,
    split_ratio,
    'IDR' as currency,
    cum_date,
    ex_date,
    recording_date,
    payment_date,
    payout_ratio_pct,
    cast(null as varchar) as dividend_safety_tier,
    current_timestamp as updated_at
from deduplicated
where rn = 1
order by cum_date desc, ticker asc
