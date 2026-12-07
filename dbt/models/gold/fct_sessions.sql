select
    session_id,
    any_value(user_key)                 as user_key,
    any_value(device)                   as device,
    min(event_ts)                       as start_ts,
    max(event_ts)                       as end_ts,
    max(event_ts) - min(event_ts)       as session_length,
    count(*)                            as n_events,
    bool_or(is_purchase)                as converted,
    sum(revenue)                        as revenue
from {{ ref('fact_events') }}
group by session_id