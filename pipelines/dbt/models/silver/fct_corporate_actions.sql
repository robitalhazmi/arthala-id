{{
    config(
        materialized='table',
        post_hook={"sql": "{{ export_lakehouse_parquet('silver/fct_corporate_actions', 'year') }}", "transaction": false}
    )
}}

with normalized_dates as (
    select
        *,
        case
            when currency = 'USD' then {{ var('usd_idr_fx_rate', 15800.0) }}
            else 1.0
        end as fx_mult,
        coalesce(ex_date, cum_date) as ref_date
    from {{ ref('stg_idx_dividends') }}
),

-- Deduplicate by (ticker, ex_date/ref_date, action_type, DPS) and prefer weekday
-- cum_date (Mon-Fri) over legacy weekend-shifted Bronze rows.
deduplicated as (
    select
        *,
        row_number() over (
            partition by
                ticker,
                ref_date,
                action_type,
                coalesce(round(dividend_per_share, 4), -1.0)
            order by
                case when extract(isodow from cum_date) <= 5 then 0 else 1 end asc,
                coalesce(payment_date, cum_date) desc,
                cum_date asc
        ) as rn
    from normalized_dates
),

deduped_clean as (
    select * from deduplicated where rn = 1
),

-- Track issuers that already paid an RUPST final cash dividend in Mar-May of a given
-- calendar year so a subsequent June payout (e.g. BBCA Jun 2026 Q1 interim) maps to FY Y
-- while a June/early-July primary RUPST final (e.g. TLKM/UNVR) maps to FY Y-1.
mar_may_finals as (
    select
        ticker,
        cast(extract(year from ref_date) as integer) as ref_year,
        min(ref_date) as earliest_mar_may_ex_date
    from deduped_clean
    where action_type = 'CASH_DIVIDEND'
      and extract(month from ref_date) between 3 and 5
    group by ticker, cast(extract(year from ref_date) as integer)
),

with_fiscal_year as (
    select
        d.*,
        case
            when d.action_type <> 'CASH_DIVIDEND'
            then coalesce(d.fiscal_year, cast(extract(year from d.ref_date) as integer))
            when extract(month from d.ref_date) <= 5
            then cast(extract(year from d.ref_date) as integer) - 1
            when extract(month from d.ref_date) = 6
                 or (extract(month from d.ref_date) = 7 and extract(day from d.ref_date) <= 10)
            then case
                when mm.earliest_mar_may_ex_date is not null
                     and mm.earliest_mar_may_ex_date < d.ref_date
                then cast(extract(year from d.ref_date) as integer)
                else cast(extract(year from d.ref_date) as integer) - 1
            end
            else cast(extract(year from d.ref_date) as integer)
        end as inferred_fiscal_year
    from deduped_clean d
    left join mar_may_finals mm
        on mm.ticker = d.ticker
       and mm.ref_year = cast(extract(year from d.ref_date) as integer)
),

-- Latest full-year or annualized EPS per (ticker, fiscal_year) for payout_ratio_pct derivation.
fy_eps as (
    select
        ticker,
        fiscal_year,
        case
            when fiscal_quarter = 4 then eps
            else round(eps * (4.0 / cast(fiscal_quarter as double)), 4)
        end as annualized_fy_eps,
        row_number() over (
            partition by ticker, fiscal_year
            order by fiscal_quarter desc, filing_date desc
        ) as rn
    from {{ ref('fct_quarterly_financials') }}
    where eps is not null
      and eps > 0.0
)

select
    d.ticker
        || '_' || strftime(d.cum_date, '%Y-%m-%d')
        || '_' || d.action_type
        || '_' || cast(coalesce(round(d.dividend_per_share * d.fx_mult, 4), 0.0) as varchar)
        as corporate_action_key,
    d.ticker,
    d.action_type,
    cast(extract(year from d.cum_date) as integer) as year,
    d.inferred_fiscal_year as fiscal_year,
    case
        when d.dividend_per_share is not null then round(d.dividend_per_share * d.fx_mult, 4)
        else null
    end as dividend_per_share,
    d.split_ratio,
    'IDR' as currency,
    d.cum_date,
    d.ex_date,
    d.recording_date,
    d.payment_date,
    coalesce(
        d.payout_ratio_pct,
        case
            when d.action_type = 'CASH_DIVIDEND'
                 and d.dividend_per_share is not null
                 and d.dividend_per_share > 0.0
                 and e.annualized_fy_eps is not null
                 and e.annualized_fy_eps > 0.0
            then greatest(
                0.0,
                least(
                    500.0,
                    round(((d.dividend_per_share * d.fx_mult) / e.annualized_fy_eps) * 100.0, 2)
                )
            )
            else null
        end
    ) as payout_ratio_pct,
    cast(null as varchar) as dividend_safety_tier,
    current_timestamp as updated_at
from with_fiscal_year d
left join fy_eps e
    on e.ticker = d.ticker
   and e.fiscal_year = d.inferred_fiscal_year
   and e.rn = 1
order by d.cum_date desc, d.ticker asc
