select
    i + 1 as customer_id,
    'Customer ' || i as customer_name,
    ['north', 'south', 'east', 'west'][1 + i % 4] as region,
    ['US', 'CA', 'GB'][1 + i % 3] as country_code,
    ['en', 'fr', 'es'][1 + (i // 3) % 3] as preferred_language,
    date '2020-01-01' + (i % 1461)::integer as signup_date,
    ['referral', 'organic', 'paid', 'partner'][1 + (i // 7) % 4] as acquisition_channel,
    i % 5 <> 0 as marketing_consent
from range({{ 2000 * demo_scale() }}) customer_keys(i)
