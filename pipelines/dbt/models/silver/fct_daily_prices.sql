{{
    config(
        materialized='table',
        post_hook={"sql": "{{ export_lakehouse_parquet('silver/fct_daily_prices', 'year_month') }}", "transaction": false}
    )
}}

with deduplicated as (
    select
        ticker,
        trade_date,
        open_price,
        high_price,
        low_price,
        close_price,
        adj_close,
        volume,
        source,
        row_number() over (
            partition by ticker, trade_date
            order by
                case source
                    when 'yfinance' then 1
                    when 'idx' then 2
                    when 'fixtures' then 3
                    else 4
                end asc
        ) as rn
    from {{ ref('stg_idx_ohlcv') }}
),

with_lags as (
    select
        ticker || '_' || strftime(trade_date, '%Y-%m-%d') as price_key,
        ticker,
        trade_date,
        cast(extract(year from trade_date) as integer) as year,
        lpad(cast(extract(month from trade_date) as varchar), 2, '0') as month,
        open_price,
        high_price,
        low_price,
        close_price,
        adj_close,
        volume,
        lag(close_price) over (
            partition by ticker
            order by trade_date asc
        ) as prev_close_price,
        source
    from deduplicated
    where rn = 1
)

select
    price_key,
    ticker,
    trade_date,
    year,
    month,
    open_price,
    high_price,
    low_price,
    close_price,
    adj_close,
    volume,
    prev_close_price,
    coalesce(
        round(((close_price - prev_close_price) / nullif(prev_close_price, 0.0)) * 100.0, 4),
        0.0
    ) as daily_change_pct,
    source,
    current_timestamp as updated_at
from with_lags
order by ticker, trade_date
