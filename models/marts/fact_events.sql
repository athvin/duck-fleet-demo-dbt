{{ config(
    materialized='incremental',
    unique_key='event_id',
    incremental_strategy=var('event_incremental_strategy', 'merge')
) }}

{% set cutoff = var('event_cutoff', 1000000 * demo_scale()) | int %}
{% if cutoff < 1 %}
    {{ exceptions.raise_compiler_error("event_cutoff must be a positive event ID boundary") }}
{% endif %}

select event_id, customer_id, event_at, amount, channel
from {{ ref('raw_events') }}
where event_id < {{ cutoff }}
{% if is_incremental() %}
  -- Revisit the last 1,000 keys so both strategies exercise matching rows.
  and event_id >= (
      select greatest(coalesce(max(event_id) + 1, 0) - 1000, 0)
      from {{ this }}
  )
{% endif %}
