-- Isolated pod at the marts default (2 CPU / 4Gi): a join plus aggregation.
select
    c.customer_id,
    c.name,
    c.region,
    count(*) as orders,
    sum(e.amount) as lifetime_value,
    min(e.event_at) as first_order_at,
    max(e.event_at) as last_order_at
from {{ ref('raw_events') }} e
join {{ ref('stg_customers') }} c using (customer_id)
group by all
