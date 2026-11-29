{{ config(meta={'platform': {'cpu': 2, 'memory': '2Gi', 'disk': '2Gi',
                             'tags': {'team': 'demo', 'tier': 'transform'}}}) }}

with ordered as (
    select
        customer_id,
        event_at,
        channel,
        lag(event_at) over visits as previous_at,
        lag(channel) over visits as previous_channel
    from {{ ref('raw_events') }}
    where event_id < 30000000
    window visits as (partition by customer_id order by event_at, event_id)
)
select
    customer_id,
    count(*) as events,
    count(*) filter (where previous_at is null or event_at - previous_at > interval '15 minutes') as sessions,
    count(*) filter (where channel <> previous_channel) as channel_changes
from ordered
group by customer_id
