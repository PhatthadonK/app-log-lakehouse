select
    session_id,
    -- a session can mix '-1' (event with null user_id) and the real user: prefer the real one
    coalesce(max(user_key) filter (where user_key <> '-1'), '-1') as user_key,
    any_value(device)                   as device,
    min(event_ts)                       as start_ts,
    max(event_ts)                       as end_ts,
    max(event_ts) - min(event_ts)       as session_length,
    count(*)                            as n_events,
    bool_or(is_purchase)                as converted,
    sum(revenue)                        as revenue
from {{ ref('fact_events') }}
group by session_id