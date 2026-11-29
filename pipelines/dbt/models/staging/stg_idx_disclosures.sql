with raw_source as (
    select *
    from {{ read_bronze_source('bronze/idx_disclosures_raw/*/*.parquet', 'bronze_idx_disclosures_raw.csv', false) }}
)

select
    trim(cast(disclosure_id as varchar)) as disclosure_id,
    upper(trim(cast(ticker as varchar))) as ticker,
    cast(published_at as timestamptz) as published_at,
    trim(cast(title as varchar)) as title,
    coalesce(nullif(upper(trim(cast(category as varchar))), ''), 'GENERAL') as category,
    try_cast(attachment_url as varchar) as attachment_url,
    trim(cast(filing_hash as varchar)) as filing_hash,
    coalesce(nullif(trim(cast(source as varchar)), ''), 'idx') as source
from raw_source
where disclosure_id is not null
  and ticker is not null
