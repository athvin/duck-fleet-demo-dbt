select
    i + 1 as order_line_id,
    i // 4 + 1 as order_id,
    (i * 7919 + (i // 4) * 17) % {{ 500 * demo_scale() }} + 1 as product_id,
    i % 4 + 1 as line_number,
    i % 5 + 1 as quantity,
    ((i % 5) * 0.025)::decimal(4,3) as discount_rate,
    ['standard', 'gift', 'replacement'][1 + (i // 9) % 3] as line_type
from range({{ 400000 * demo_scale() }}) line_keys(i)
