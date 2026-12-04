{#- Scales 1 and 10 keep the marts default (2 CPU, 4Gi, 2Gi disk). At 100 the 40 million
    order lines no longer fit that disk: the join spilled all 1.5 GiB of temp disk and
    failed with out_of_temp_disk on er-dev (2026-12-04). -#}
{% set shape = {1: [2, '4Gi', '2Gi'], 10: [2, '4Gi', '2Gi'], 100: [4, '16Gi', '16Gi']}[demo_scale()] %}
{{ config(meta={'platform': {'cpu': shape[0], 'memory': shape[1], 'disk': shape[2],
                             'tags': {'team': 'demo', 'tier': 'transform'}}}) }}
select customer_id,
    count(distinct order_id) as orders,
    max(customer_order_sequence) as latest_order_sequence,
    count(distinct product_id) as distinct_products,
    sum(quantity) as units,
    sum(net_revenue) as net_revenue
from {{ ref('order_line_facts') }}
group by customer_id
