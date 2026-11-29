select
    l.order_line_id, l.line_number, l.quantity, l.discount_rate, l.line_type,
    o.order_id, o.ordered_at, o.order_date, o.customer_order_sequence, o.sales_channel,
    o.payment_method, o.ship_country, o.order_status, o.currency, o.expedited,
    c.customer_id, c.customer_name, c.region, c.country_code, c.preferred_language,
    c.signup_date, c.signup_year, c.acquisition_channel, c.marketing_consent,
    p.product_id, p.sku, p.product_name, p.category, p.department, p.brand, p.color,
    p.unit_cost, p.list_price, p.unit_margin, p.launch_date,
    (l.discounted_units * p.list_price)::decimal(18,2) as net_revenue,
    (l.quantity * p.unit_cost)::decimal(18,2) as cost_of_goods
from {{ ref('stg_shop_order_lines') }} l
join {{ ref('stg_shop_orders') }} o using (order_id)
join {{ ref('stg_shop_customers') }} c on c.customer_id = o.customer_id
join {{ ref('stg_shop_products') }} p using (product_id)
