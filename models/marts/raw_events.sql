{% set scale = demo_scale() %}
{#- At 100 the single 3-billion-row statement runs close to the gateway's 600 s cap: on
    12 CPUs it finished once at 10m13s and was interrupted once at 10m30s, pod start
    included (er-dev, 2026-12-04). It gets the policy's full 16 CPUs there. -#}
{% set shape = {1: [3, '8Gi', '2Gi'], 10: [4, '16Gi', '8Gi'], 100: [16, '64Gi', '16Gi']}[scale] %}
{{ config(meta={'platform': {'cpu': var('raw_events_cpu', shape[0]), 'memory': shape[1], 'disk': shape[2],
                             'tags': {'team': 'demo', 'tier': 'transform'}}}) }}
select
    i as event_id,
    current_timestamp as loaded_at,
    (hash(i) % 200 + 200) % 200 + 1 as customer_id,
    timestamp '2026-01-01' + to_seconds(i % 28512000) as event_at,
    round(((hash(i * 7) % 50000 + 50000) % 50000) / 100.0, 2)::decimal(18, 2) as amount,
    case (hash(i * 13) % 4 + 4) % 4
        when 0 then 'web' when 1 then 'mobile' when 2 then 'store' else 'partner'
    end as channel
from range({{ 30000000 * scale }}) t(i)
