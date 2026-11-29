select
    i + 1 as product_id,
    'SKU-' || lpad(i::varchar, 8, '0') as sku,
    'Product ' || i as product_name,
    ['home', 'outdoors', 'books', 'food', 'clothing'][1 + i % 5] as category,
    ['retail', 'specialty'][1 + (i // 5) % 2] as department,
    'Brand ' || (i % 19) as brand,
    ['blue', 'white', 'green', 'black'][1 + (i // 3) % 4] as color,
    ((500 + i % 9000) / 100.0)::decimal(12,2) as unit_cost,
    ((850 + i % 9500) / 100.0)::decimal(12,2) as list_price,
    date '2020-01-01' + (i % 1200)::integer as launch_date
from range({{ 500 * demo_scale() }}) product_keys(i)
