-- Item catalog comes from the seed (reference data), not from events:
-- every item gets its real category and list price, even if no one bought it yet.
with seen as (
    select item_id, min(event_date) as first_seen_date
    from {{ ref('events_clean') }}
    where item_id is not null
    group by item_id
)

select
    md5(i.item_id)          as item_key,
    i.item_id,
    i.category,
    i.price                 as list_price,
    s.first_seen_date
from {{ ref('items') }} as i
left join seen as s using (item_id)
