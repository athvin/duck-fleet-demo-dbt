{{ config(enabled=var('demo_failure', '') == 'policy', materialized='table',
          meta={'platform': {'cpu': 17, 'memory': '1Gi', 'disk': '1Gi', 'tags': {'team': 'demo'}}}) }}

select 1 as example
