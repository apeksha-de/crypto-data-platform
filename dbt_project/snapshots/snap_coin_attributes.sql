-- SCD Type 2 via dbt snapshot.
-- Tracks how a coin's attributes change over time — dbt auto-manages
-- dbt_valid_from / dbt_valid_to / current-version bookkeeping.
-- This is the SCD2 you implemented manually in Spark at Accenture, done declaratively.
{% snapshot snap_coin_attributes %}
{{
  config(
    target_schema='snapshots',
    unique_key='coin_id',
    strategy='check',
    check_cols=['symbol', 'coin_name', 'market_cap'],
    invalidate_hard_deletes=True
  )
}}
select
    coin_id,
    symbol,
    coin_name,
    market_cap
from {{ ref('stg_crypto_prices') }}
{% endsnapshot %}
