select customer_id, orders, latest_order_sequence, distinct_products, units, net_revenue
from {{ ref('customer_order_metrics') }}
