{% set demo_failure = var('demo_failure', '') %}
{{ config(enabled=demo_failure in ['warn', 'error'], severity='warn' if demo_failure == 'warn' else 'error') }}

select order_id, amount
from (values (1, 10), (2, -1)) as orders(order_id, amount)
where amount < 0
