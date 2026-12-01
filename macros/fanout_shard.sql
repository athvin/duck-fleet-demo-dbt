{% macro fanout_shard(shard) %}
select channel, count(*) as orders, sum(amount) as revenue, {{ shard }} as shard
from {{ ref('raw_events') }}
where event_id % 16 = {{ shard - 1 }}
group by channel
{% endmacro %}
