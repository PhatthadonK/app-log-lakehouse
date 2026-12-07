-- Silver layer as plain DuckDB SQL: the SAME logic as dbt/models/silver/events_clean.sql,
-- taken from `dbt compile --select events_clean` with two changes:
--   1. the source `lake.bronze.raw_events` is a view named bronze_input over a Parquet file
--   2. ingest_delay (INTERVAL) is ingest_delay_us (microseconds), because Iceberg has no interval
--      type and the Spark output has to match column for column
-- If you change the dbt model, regenerate this file the same way.
with src as (
    select *
    from bronze_input
    where not coalesce(parse_error, false)
),

parsed as (
    select
        *,
        case
            -- '2026/11/28 05:00:00' (no zone, written in UTC)
            when event_ts like '____/__/__ __:__:__'
                then try_strptime(event_ts, '%Y/%m/%d %H:%M:%S') at time zone 'UTC'
            -- '1795842000' (epoch seconds)
            when regexp_full_match(event_ts, '[0-9]+')
                then to_timestamp(try_cast(event_ts as bigint))
            -- '2026-11-28T05:00:00+00:00' (ISO 8601 with offset)
            else try_cast(event_ts as timestamptz)
        end as event_ts_parsed
    from src
),

windowed as (
    select *
    from parsed
    where event_ts_parsed is not null
),

deduped as (
    select *
    from windowed
    qualify row_number() over (
        partition by event_id
        order by kafka_partition, kafka_offset
    ) = 1
)

select
    event_id,
    user_id,
    user_id is null                         as is_user_missing,
    session_id,
    lower(trim(event_type))                 as event_type,
    item_id,
    try_cast(price as decimal(10, 2))       as price,
    lower(trim(device))                     as device,
    upper(trim(country))                    as country,
    event_ts_parsed                         as event_ts,
    cast(event_ts_parsed as date)           as event_date,
    kafka_timestamp,
    ingest_ts,
    epoch_us(ingest_ts) - epoch_us(event_ts_parsed) as ingest_delay_us,
    kafka_partition,
    kafka_offset
from deduped
