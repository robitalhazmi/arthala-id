with raw_source as (
    select *
    from {{ read_bronze_source('bronze/idx_special_monitoring/*/*.parquet', 'bronze_idx_special_monitoring.csv', true) }}
)

select
    upper(trim(cast(ticker as varchar))) as ticker,
    trim(cast(company_name as varchar)) as company_name,
    cast(as_of_date as date) as as_of_date,
    coalesce(nullif(trim(cast(listing_board as varchar)), ''), 'Main') as listing_board,
    coalesce(cast(special_notations as varchar), '[]') as special_notations_raw,
    cast(is_fca_monitoring as boolean) as is_fca_monitoring,
    coalesce(nullif(trim(cast(sector as varchar)), ''), 'Unclassified') as sector,
    coalesce(nullif(trim(cast(sub_sector as varchar)), ''), 'Unclassified') as sub_sector
from raw_source
where ticker is not null
  and as_of_date is not null
