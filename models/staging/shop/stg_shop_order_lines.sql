select *, quantity * (1 - discount_rate) as discounted_units from {{ ref('shop_order_lines') }}
