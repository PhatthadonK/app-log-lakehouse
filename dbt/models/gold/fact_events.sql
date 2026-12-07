select
    e.event_id,
    coalesce(md5(e.user_id), '-1')                      as user_key,
    md5(e.item_id)                                      as item_key,
    cast(strftime(e.event_date, '%Y%m%d') as integer)   as date_key,
    e.session_id,
    e.event_type,
    e.device,
    e.event_ts,
    e.event_type = 'purchase'                           as is_purchase,
    case when e.event_type = 'purchase' then e.price else 0 end as revenue
from {{ ref('events_clean') }} as e