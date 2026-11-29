select *, extract(year from signup_date)::integer as signup_year from {{ ref('shop_customers') }}
