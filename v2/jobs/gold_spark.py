"""Gold layer in Spark SQL: the same 5 tables as dbt/models/gold/*.sql.

    spark-submit v2/jobs/gold_spark.py [--silver v2.silver.events_clean] [--target rest]

Reads the silver Iceberg table and writes <target>.gold.{dim_date,dim_item,dim_user,fact_events,fct_sessions}.
Packages (Iceberg runtime + AWS bundle) are set in build_spark().

DuckDB -> Spark SQL differences handled here (each one is a silent-wrong-answer risk):
  generate_series(a, b, interval 1 day)  -> explode(sequence(a, b, interval 1 day))
  strftime(d, '%Y%m%d')                  -> date_format(d, 'yyyyMMdd')
  dayname(d)                             -> date_format(d, 'EEEE')
  isodow(d)  (Mon=1 .. Sun=7)            -> weekday(d) + 1   (NOT dayofweek: Sunday=1)
  arg_min(x, ts)                         -> min_by(x, ts)
  max(x) FILTER (WHERE ...)              -> max(CASE WHEN ... THEN x END)
  max(ts) - min(ts)  (an INTERVAL)       -> unix_micros(max) - unix_micros(min), as session_length_us
  null::varchar                          -> cast(null as string)
"""

import argparse

from silver_spark import build_spark

ITEMS_CSV = "dbt/seeds/items.csv"
ITEMS_SCHEMA = "item_id string, category string, price decimal(10,2)"


def build_gold(spark, silver: str) -> dict:
    """Return {table_name: DataFrame}. Keys and logic mirror the dbt models."""
    spark.read.table(silver).createOrReplaceTempView("events_clean")
    spark.read.csv(ITEMS_CSV, header=True, schema=ITEMS_SCHEMA).createOrReplaceTempView("items")

    dim_date = spark.sql("""
        with bounds as (
            select min(event_date) as min_date, max(event_date) as max_date
            from events_clean
        ),
        days as (
            select explode(sequence(min_date, max_date, interval 1 day)) as date
            from bounds
        )
        select
            cast(date_format(date, 'yyyyMMdd') as int)   as date_key,
            date,
            date_format(date, 'EEEE')                    as day_name,
            weekday(date) + 1                            as day_of_week,
            weekofyear(date)                             as week,
            cast(date_trunc('week', date) as date)       as week_start,
            month(date)                                  as month,
            (weekday(date) + 1) in (6, 7)                as is_weekend
        from days
    """)

    dim_item = spark.sql("""
        with seen as (
            select item_id, min(event_date) as first_seen_date
            from events_clean
            where item_id is not null
            group by item_id
        )
        select
            md5(i.item_id)  as item_key,
            i.item_id,
            i.category,
            i.price         as list_price,
            s.first_seen_date
        from items as i
        left join seen as s using (item_id)
    """)

    dim_user = spark.sql("""
        with users as (
            select
                md5(user_id)               as user_key,
                user_id,
                min(event_date)            as first_seen_date,
                min_by(country, event_ts)  as country,
                min_by(device, event_ts)   as first_device
            from events_clean
            where user_id is not null
            group by user_id
        ),
        unknown as (
            select
                '-1'                        as user_key,
                cast(null as string)        as user_id,
                cast(null as date)          as first_seen_date,
                'Unknown'                   as country,
                'Unknown'                   as first_device
        )
        select * from users
        union all
        select * from unknown
    """)

    fact_events = spark.sql("""
        select
            e.event_id,
            coalesce(md5(e.user_id), '-1')                       as user_key,
            md5(e.item_id)                                       as item_key,
            cast(date_format(e.event_date, 'yyyyMMdd') as int)   as date_key,
            e.session_id,
            e.event_type,
            e.device,
            e.event_ts,
            e.event_type = 'purchase'                            as is_purchase,
            case when e.event_type = 'purchase' then e.price else 0 end as revenue
        from events_clean as e
    """)
    fact_events.createOrReplaceTempView("fact_events")

    fct_sessions = spark.sql("""
        select
            session_id,
            -- a session can mix '-1' (event with null user_id) and the real user: prefer the real one
            coalesce(max(case when user_key <> '-1' then user_key end), '-1') as user_key,
            any_value(device)                                as device,
            min(event_ts)                                    as start_ts,
            max(event_ts)                                    as end_ts,
            unix_micros(max(event_ts)) - unix_micros(min(event_ts)) as session_length_us,
            count(*)                                         as n_events,
            bool_or(is_purchase)                             as converted,
            sum(revenue)                                     as revenue
        from fact_events
        group by session_id
    """)

    return {
        "dim_date": dim_date,
        "dim_item": dim_item,
        "dim_user": dim_user,
        "fact_events": fact_events,
        "fct_sessions": fct_sessions,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--silver", default="v2.silver.events_clean", help="source silver table")
    parser.add_argument("--target", default="rest", help="Iceberg catalog to write gold into")
    args = parser.parse_args()

    spark = build_spark("gold_spark")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {args.target}.gold")

    for name, df in build_gold(spark, args.silver).items():
        # createOrReplace = full rebuild, like dbt `materialized: table`
        df.writeTo(f"{args.target}.gold.{name}").using("iceberg").createOrReplace()
        print(f"{args.target}.gold.{name}: {spark.read.table(f'{args.target}.gold.{name}').count():,} rows")

    spark.stop()


if __name__ == "__main__":
    main()
