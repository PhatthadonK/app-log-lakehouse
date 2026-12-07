select
    md5(item_id)                        as item_key,
    item_id,
    min(event_date)                     as first_seen_date,
    max(price)                          as list_price
from {{ ref('events_clean') }}
where item_id is not null
group by item_id