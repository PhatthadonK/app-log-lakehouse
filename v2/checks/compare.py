"""Prove "same results, two engines": compare three silver outputs with EXCEPT ALL, both directions.

  dbt     v2/data/dbt_silver.parquet        silver.events_clean built by dbt in the lakehouse
  duckdb  v2/data/out/duckdb_1x.parquet     v2/benchmark/silver_duckdb.sql run on bronze_1x.parquet
  spark   v2/data/out/spark_1x.parquet/     v2/jobs/silver_spark.py run on bronze_1x.parquet

Produce the last two first:
  docker compose --profile v2 run --rm spark python3 v2/benchmark/benchmark.py run --engine duckdb --scale 1
  docker compose --profile v2 run --rm spark /opt/spark/bin/spark-submit v2/benchmark/benchmark.py run --engine spark --scale 1

Every pair must return 0 rows in both directions. Columns are listed explicitly; dbt's INTERVAL
column `ingest_delay` is compared as microseconds (ingest_delay_us), like the Spark output.
"""

import sys

import duckdb

COLUMNS = [
    "event_id", "user_id", "is_user_missing", "session_id", "event_type", "item_id", "price",
    "device", "country", "event_ts", "event_date", "kafka_timestamp", "ingest_ts",
    "ingest_delay_us", "kafka_partition", "kafka_offset",
]
COLS = ", ".join(COLUMNS)

con = duckdb.connect()
con.sql("SET TimeZone = 'UTC'")  # TIMESTAMPTZ compares as instants, but print them in UTC

con.sql(f"""
    CREATE VIEW dbt AS
    SELECT {COLS.replace('ingest_delay_us', 'epoch_us(ingest_ts) - epoch_us(event_ts) AS ingest_delay_us')}
    FROM read_parquet('v2/data/dbt_silver.parquet')
""")
con.sql(f"CREATE VIEW duckdb AS SELECT {COLS} FROM read_parquet('v2/data/out/duckdb_1x.parquet')")
# Spark's Parquet has no zone; cast to TIMESTAMPTZ so the instants compare against dbt's
spark_cols = ", ".join(
    f"CAST({c} AS TIMESTAMPTZ) AS {c}" if c in ("event_ts", "kafka_timestamp", "ingest_ts") else c
    for c in COLUMNS)
con.sql(f"CREATE VIEW spark AS SELECT {spark_cols} FROM read_parquet('v2/data/out/spark_1x.parquet/*.parquet')")

failures = 0
for name in ("dbt", "duckdb", "spark"):
    print(f"{name:7s} rows: {con.sql(f'SELECT count(*) FROM {name}').fetchone()[0]:,}")
print()
for a, b in (("duckdb", "spark"), ("dbt", "duckdb"), ("dbt", "spark")):
    for left, right in ((a, b), (b, a)):
        n = con.sql(f"SELECT count(*) FROM (SELECT * FROM {left} EXCEPT ALL SELECT * FROM {right})").fetchone()[0]
        status = "OK" if n == 0 else "MISMATCH"
        failures += n != 0
        print(f"{left:7s} EXCEPT ALL {right:7s}: {n:6,} rows  {status}")
        if n:
            print(con.sql(f"SELECT * FROM (SELECT * FROM {left} EXCEPT ALL SELECT * FROM {right}) LIMIT 3"))
sys.exit(1 if failures else 0)
