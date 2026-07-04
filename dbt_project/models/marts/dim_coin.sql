-- Gold dimension: one row per coin (current attributes).
select distinct
    coin_id,
    symbol,
    coin_name
from {{ ref('stg_crypto_prices') }}
