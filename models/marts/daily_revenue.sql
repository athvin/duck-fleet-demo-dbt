-- Isolated pod at the marts default (2 CPU / 4Gi).
select
    cast(event_at as date) as day,
    channel,
    count(*) as orders,
    sum(amount) as revenue
from {{ ref('raw_events') }}
group by all
