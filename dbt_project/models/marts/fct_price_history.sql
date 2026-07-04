-- Gold fact: INCREMENTAL model — only process new rows each run.
-- This is the cost/runtime lever product companies look for.
{{
  config(
    materialized='incremental',
    unique_key='price_key',
    incremental_strategy='delete+insert'
  )
}}

with prices as (
    select
        {{ dbt_utils.generate_surrogate_key(['coin_id', 'price_date']) }} as price_key,
        coin_id,
        price_date,
        current_price,
        market_cap,
        volume_24h,
        pct_change_24h,
        ingested_ts
    from {{ ref('stg_crypto_prices') }}

    {% if is_incremental() %}
    -- On incremental runs, only bring rows newer than what we already have.
    where ingested_ts > (select coalesce(max(ingested_ts), '1970-01-01') from {{ this }})
    {% endif %}
)
select * from prices
