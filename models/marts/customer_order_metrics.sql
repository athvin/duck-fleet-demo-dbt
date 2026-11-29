select customer_id,
    count(distinct order_id) as orders,
    max(customer_order_sequence) as latest_order_sequence,
    count(distinct product_id) as distinct_products,
    sum(quantity) as units,
    sum(net_revenue) as net_revenue
from {{ ref('order_line_facts') }}
group by customer_id
