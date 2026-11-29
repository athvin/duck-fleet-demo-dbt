{{ config(meta={'platform': {'cpu': 2, 'memory': '4Gi', 'disk': '2Gi', 'tags': {'team': 'demo'}}}) }}

with raw_total as (
    select sum(amount) as revenue from {{ ref('raw_events') }}
),
mart_total as (
    select sum(revenue) as revenue from {{ ref('daily_revenue') }}
)
select raw_total.revenue as raw_revenue, mart_total.revenue as daily_revenue
from raw_total cross join mart_total
where raw_total.revenue is distinct from mart_total.revenue
