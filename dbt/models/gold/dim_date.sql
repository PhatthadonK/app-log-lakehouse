with bounds as (
    select min(event_date) as min_date, max(event_date) as max_date
    from {{ ref('events_clean') }}
),

days as (
    select cast(d as date) as date
    from bounds,
         generate_series(min_date, max_date, interval 1 day) as t(d)
)

select
    cast(strftime(date, '%Y%m%d') as integer)   as date_key,
    date,
    dayname(date)                               as day_name,
    isodow(date)                                as day_of_week,
    weekofyear(date)                            as week,
    cast(date_trunc('week', date) as date)      as week_start,
    month(date)                                 as month,
    isodow(date) in (6, 7)                      as is_weekend
from days