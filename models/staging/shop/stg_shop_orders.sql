select *,
    cast(ordered_at as date) as order_date,
    row_number() over (partition by customer_id order by ordered_at, order_id) as customer_order_sequence
from {{ ref('shop_orders') }}
