-- Staging: light cleanup + renaming only. One staging model per source (dbt convention).
with source as (
    select * from {{ source('raw', 'crypto_prices') }}
)
select
    coin_id,
    lower(symbol)                               as symbol,
    name                                        as coin_name,
    current_price,
    market_cap,
    volume_24h,
    pct_change_24h,
    last_updated_ts,
    ingested_ts,
    price_date
from source
where current_price is not null
