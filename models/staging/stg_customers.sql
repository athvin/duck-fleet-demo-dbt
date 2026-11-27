-- Persistent tier: a thin view over the seed. No compute requested.
select customer_id, name, region, signup_date
from {{ ref('customers') }}
