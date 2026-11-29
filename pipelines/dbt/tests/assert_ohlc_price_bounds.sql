-- Singular test: OHLC price bounds must hold for every Silver daily price row.
select
    price_key,
    ticker,
    trade_date,
    open_price,
    high_price,
    low_price,
    close_price
from {{ ref('fct_daily_prices') }}
where high_price < greatest(open_price, close_price, low_price)
   or low_price > least(open_price, close_price, high_price)
