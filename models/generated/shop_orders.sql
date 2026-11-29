select
    i + 1 as order_id,
    (i * 15485863) % {{ 2000 * demo_scale() }} + 1 as customer_id,
    timestamp '2025-01-01' + to_seconds(i * 17) as ordered_at,
    ['web', 'store', 'mobile'][1 + i % 3] as sales_channel,
    ['card', 'wallet', 'bank'][1 + (i // 3) % 3] as payment_method,
    ['US', 'CA', 'GB'][1 + (i // 7) % 3] as ship_country,
    ['completed', 'shipped', 'pending'][1 + (i // 11) % 3] as order_status,
    'USD' as currency,
    i % 13 = 0 as expedited
from range({{ 100000 * demo_scale() }}) order_keys(i)
