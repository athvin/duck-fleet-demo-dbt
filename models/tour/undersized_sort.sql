{{ config(enabled=var('demo_failure', '') == 'capacity', materialized='table',
          meta={'platform': {'cpu': 1, 'memory': '1Gi', 'disk': '1Gi', 'tags': {'team': 'demo'}}}) }}

select i as event_id, md5(i::varchar) as event_key, md5((i + 1)::varchar) as next_key
from range(30000000) as events(i)
order by event_key, next_key
