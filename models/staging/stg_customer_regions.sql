{% set revision = var('customer_region_revision', 1) %}
{% if revision not in [1, 2] %}
    {{ exceptions.raise_compiler_error("customer_region_revision must be 1 or 2") }}
{% endif %}

select
    customer_id,
    case
        when {{ revision }} = 2 and customer_id = 1 then 'north'
        when {{ revision }} = 2 and customer_id = 2 then 'west'
        when {{ revision }} = 2 and customer_id = 3 then 'east'
        else region
    end as region,
    case when {{ revision }} = 2 and customer_id in (1, 2, 3)
         then timestamp '2026-02-01 00:00:00' else timestamp '2026-01-01 00:00:00'
    end as updated_at
from {{ ref('stg_customers') }}
