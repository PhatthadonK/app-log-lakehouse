with users as (
    select
        md5(user_id)                    as user_key,
        user_id,
        min(event_date)                 as first_seen_date,
        arg_min(country, event_ts)      as country,
        arg_min(device, event_ts)       as first_device
    from {{ ref('events_clean') }}
    where user_id is not null
    group by user_id
),

unknown as (
    select
        '-1'                as user_key,
        null::varchar       as user_id,
        null::date          as first_seen_date,
        'Unknown'           as country,
        'Unknown'           as first_device
)

select * from users
union all
select * from unknown