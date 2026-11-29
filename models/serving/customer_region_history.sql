select customer_id, region, dbt_valid_from as valid_from, dbt_valid_to as valid_to
from {{ ref('customer_regions') }}
