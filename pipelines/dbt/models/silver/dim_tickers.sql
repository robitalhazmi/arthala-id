{{
    config(
        materialized='table',
        post_hook={"sql": "{{ export_lakehouse_parquet('silver/dim_tickers', 'single') }}", "transaction": false}
    )
}}

with all_tickers as (
    select distinct ticker from {{ ref('stg_idx_special_monitoring') }}
    union
    select distinct ticker from {{ ref('stg_idx_financials') }}
    union
    select distinct ticker from {{ ref('stg_idx_ohlcv') }}
),

latest_monitoring as (
    select
        ticker,
        company_name,
        as_of_date,
        listing_board,
        special_notations_raw,
        is_fca_monitoring,
        sector,
        sub_sector,
        row_number() over (
            partition by ticker
            order by as_of_date desc
        ) as rn
    from {{ ref('stg_idx_special_monitoring') }}
)

select
    t.ticker,
    coalesce(m.company_name, 'PT ' || t.ticker || ' Tbk') as company_name,
    coalesce(m.sector, 'Unclassified') as sector,
    coalesce(m.sub_sector, 'Unclassified') as sub_sector,
    case
        when m.listing_board in ('Main', 'Development', 'Acceleration', 'Watchlist')
        then m.listing_board
        else 'Main'
    end as listing_board,
    case
        when m.special_notations_raw is null
          or trim(replace(replace(replace(replace(m.special_notations_raw, '[', ''), ']', ''), '"', ''), '''', '')) = ''
        then cast([] as varchar[])
        else list_transform(
            string_split(
                replace(replace(replace(replace(m.special_notations_raw, '[', ''), ']', ''), '"', ''), '''', ''),
                ','
            ),
            lambda x: trim(x)
        )
    end as special_notations,
    coalesce(m.is_fca_monitoring, false) as is_fca_monitoring,
    (
        t.ticker in (
            {% for bank_tkr in var('banking_tickers') -%}
                '{{ bank_tkr }}'{% if not loop.last %}, {% endif %}
            {%- endfor %}
        )
        or lower(coalesce(m.sub_sector, '')) like '%bank%'
    ) as is_banking_sector,
    true as is_active,
    m.as_of_date,
    current_timestamp as updated_at
from all_tickers t
left join latest_monitoring m
    on t.ticker = m.ticker
   and m.rn = 1
order by t.ticker
