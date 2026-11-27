-- Persistent tier: a small, quick read over an already-built mart.
select customer_id, name, region, lifetime_value
from {{ ref('customer_ltv') }}
order by lifetime_value desc
limit 10
