"""Iceberg time travel, the counterpart of the DuckLake snapshot demo.

Writes silver in two commits (first the older half of the events, then the rest), then reads
the table as it was after the first commit.

    spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0 \
        v2/demos/iceberg_time_travel.py

DuckLake vs Iceberg, what you will see here:
  * DuckLake keeps snapshots as rows in a SQL catalog (ducklake_snapshots, one file or Postgres).
  * Iceberg keeps them as metadata files next to the data (v2/warehouse/.../metadata/*.json plus
    manifest lists); a catalog only points at the current one. No database is needed to read it.
"""
from pyspark.sql import functions as F

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))  # silver_spark lives in v2/jobs
from silver_spark import build_spark, to_silver

TABLE = "v2.silver.events_clean_tt"

spark = build_spark("iceberg_time_travel")
silver = to_silver(spark.read.parquet("v2/data/bronze_1x.parquet")).cache()
cutoff = silver.select(F.percentile_approx(F.unix_seconds("event_ts"), 0.5)).first()[0]
older = silver.where(F.unix_seconds("event_ts") < cutoff)
newer = silver.where(F.unix_seconds("event_ts") >= cutoff)

older.writeTo(TABLE).partitionedBy(F.days("event_ts")).createOrReplace()   # snapshot 1
newer.writeTo(TABLE).append()                                               # snapshot 2

print("\n== snapshots (metadata table v2.silver.events_clean_tt.snapshots)")
snaps = spark.sql(f"SELECT snapshot_id, committed_at, operation, summary['added-records'] AS added "
                  f"FROM {TABLE}.snapshots ORDER BY committed_at")
snaps.show(truncate=False)

ids = [r.snapshot_id for r in snaps.collect()]
for i, sid in enumerate(ids, 1):
    n = spark.sql(f"SELECT count(*) AS n FROM {TABLE} VERSION AS OF {sid}").first().n
    print(f"snapshot {i} ({sid}): {n:,} rows")
now = spark.sql(f"SELECT count(*) AS n FROM {TABLE}").first().n
print(f"now: {now:,} rows (silver has {silver.count():,})")
spark.stop()
