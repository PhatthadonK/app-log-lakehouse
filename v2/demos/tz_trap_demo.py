"""Show why spark.sql.session.timeZone=UTC matters (the Spark twin of the 7-hour dbt bug)."""
from pyspark.sql import functions as F
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))  # silver_spark lives in v2/jobs
from silver_spark import build_spark

spark = build_spark("tz_trap", with_iceberg=False)
df = spark.createDataFrame([("2026/11/28 05:00:00",)], "s string")
for tz in ("UTC", "Asia/Bangkok"):
    spark.conf.set("spark.sql.session.timeZone", tz)
    ts = F.try_to_timestamp("s", F.lit("yyyy/MM/dd HH:mm:ss"))
    epoch = df.select(F.unix_seconds(ts).alias("e")).first().e   # the real instant, zone-free
    print(f"session tz {tz:13s} -> epoch {epoch} = {__import__('datetime').datetime.fromtimestamp(epoch, __import__('datetime').timezone.utc)}")
spark.stop()
