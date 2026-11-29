select *, list_price - unit_cost as unit_margin from {{ ref('shop_products') }}
