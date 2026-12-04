{#- The generated raw events with IDs in [start, stop). raw_events builds from it, and at
    the largest scale its post-hooks append further ranges with it, so every part is the
    same SQL over a different key range. -#}
{% macro raw_events_rows(start, stop) %}
select
    i as event_id,
    current_timestamp as loaded_at,
    (hash(i) % 200 + 200) % 200 + 1 as customer_id,
    timestamp '2026-01-01' + to_seconds(i % 28512000) as event_at,
    round(((hash(i * 7) % 50000 + 50000) % 50000) / 100.0, 2)::decimal(18, 2) as amount,
    case (hash(i * 13) % 4 + 4) % 4
        when 0 then 'web' when 1 then 'mobile' when 2 then 'store' else 'partner'
    end as channel
from range({{ start }}, {{ stop }}) t(i)
{% endmacro %}
