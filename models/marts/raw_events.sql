-- Isolated pod, sized up: synthesizes ~30M order events. This is the heavy
-- transformation the persistent tier should never have to absorb.
{{ config(meta={'platform': {'cpu': var('raw_events_cpu', 3), 'memory': '8Gi', 'tags': {'team': 'demo', 'tier': 'transform'}}}) }}
select
    i as event_id,
    current_timestamp as loaded_at,
    (hash(i) % 200 + 200) % 200 + 1 as customer_id,
    timestamp '2026-01-01' + to_seconds(i % 28512000) as event_at,
    round(((hash(i * 7) % 50000 + 50000) % 50000) / 100.0, 2)::decimal(18, 2) as amount,
    case (hash(i * 13) % 4 + 4) % 4
        when 0 then 'web' when 1 then 'mobile' when 2 then 'store' else 'partner'
    end as channel
from range(30000000) t(i)
