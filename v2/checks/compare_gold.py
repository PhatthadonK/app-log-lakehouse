"""Row-by-row check: Iceberg gold (read through Trino) vs DuckLake gold (dbt).

Export first:
    docker compose --profile v2 exec -T trino trino --execute "SELECT event_id, user_key, item_key, date_key, revenue FROM iceberg.gold.fact_events" --output-format CSV_HEADER | Out-File -Encoding utf8 v2/data/trino_fact.csv

Expect 0 rows in both directions.
"""

import duckdb

import os

c = duckdb.connect()
catalog = os.getenv("LAKE_CATALOG", "lakehouse/catalog.ducklake")
if catalog.startswith("postgres:"):
    c.sql("INSTALL ducklake; INSTALL postgres; LOAD ducklake; LOAD postgres")
c.sql(f"ATTACH 'ducklake:{catalog}' AS lake (READ_ONLY)")

# CSV has no NULLs: an empty item_key means NULL (events without an item)
c.sql("""
    create view t as
    select event_id, user_key, nullif(item_key, '') as item_key,
           cast(date_key as integer) as date_key,
           cast(revenue as decimal(10,2)) as revenue
    from read_csv('v2/data/trino_fact.csv', header=true, all_varchar=true)
""")
c.sql("""
    create view d as
    select event_id, user_key, item_key, date_key, cast(revenue as decimal(10,2)) as revenue
    from lake.gold.fact_events
""")

print("rows  trino:", c.sql("select count(*) from t").fetchone()[0],
      " duckdb:", c.sql("select count(*) from d").fetchone()[0])
print("trino - duckdb:", c.sql("select count(*) from (select * from t except all select * from d)").fetchone()[0])
print("duckdb - trino:", c.sql("select count(*) from (select * from d except all select * from t)").fetchone()[0])
