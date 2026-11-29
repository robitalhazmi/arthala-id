with raw_source as (
    select *
    from {{ read_bronze_source('bronze/idx_dividends_raw/*/*.parquet', 'bronze_idx_dividends_raw.csv', false) }}
)

select
    upper(trim(cast(ticker as varchar))) as ticker,
    coalesce(nullif(upper(trim(cast(action_type as varchar))), ''), 'CASH_DIVIDEND') as action_type,
    try_cast(fiscal_year as integer) as fiscal_year,
    try_cast(dividend_per_share as double) as dividend_per_share,
    try_cast(split_ratio as double) as split_ratio,
    coalesce(nullif(upper(trim(cast(currency as varchar))), ''), 'IDR') as currency,
    cast(cum_date as date) as cum_date,
    try_cast(ex_date as date) as ex_date,
    try_cast(recording_date as date) as recording_date,
    try_cast(payment_date as date) as payment_date,
    try_cast(payout_ratio_pct as double) as payout_ratio_pct
from raw_source
where ticker is not null
  and cum_date is not null
