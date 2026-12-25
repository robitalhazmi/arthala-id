with raw_source as (
    select *
    from {{ read_bronze_source('bronze/idx_ohlcv/*/*.parquet', 'bronze_idx_ohlcv.csv', true) }}
)

select
    upper(trim(cast(ticker as varchar))) as ticker,
    cast(trade_date as date) as trade_date,
    cast(open_price as double) as open_price,
    cast(high_price as double) as high_price,
    cast(low_price as double) as low_price,
    cast(close_price as double) as close_price,
    cast(volume as bigint) as volume,
    coalesce(try_cast(adj_close as double), cast(close_price as double)) as adj_close,
    coalesce(nullif(trim(cast(source as varchar)), ''), 'yfinance') as source
from raw_source
where ticker is not null
  and trade_date is not null
  {% if target.name == 'prod' %}
  -- Production Silver/Gold OHLCV strictly keeps live market bars, excluding offline
  -- holiday fixture fallbacks ('fixtures' or legacy fixture-tagged 'idx').
  and lower(trim(cast(source as varchar))) = 'yfinance'
  {% endif %}
