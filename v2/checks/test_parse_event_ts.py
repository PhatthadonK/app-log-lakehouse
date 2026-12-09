"""Spark version of the dbt unit test `parses_three_timestamp_formats_to_utc`.

The same instant in all three raw formats must parse to the same UTC value, and junk must be NULL
(Spark 4's ANSI mode would raise on a plain cast). Same fixture as dbt/models/silver/silver.yml.

    spark-submit v2/checks/test_parse_event_ts.py
"""
from datetime import datetime, timezone

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))  # silver_spark lives in v2/jobs
from silver_spark import build_spark, parse_event_ts

spark = build_spark("test_parse_event_ts", with_iceberg=False)
rows = [
    ("iso", "2026-11-28T05:00:00+00:00"),
    ("slash", "2026/11/28 05:00:00"),
    ("epoch", "1795842000"),
    ("junk", "not a date"),
]
df = spark.createDataFrame(rows, "id string, event_ts string")
got = {r.id: r.ts for r in df.select("id", parse_event_ts("event_ts").alias("ts")).collect()}

expected = datetime(2026, 11, 28, 5, 0, 0, tzinfo=timezone.utc)
for name in ("iso", "slash", "epoch"):
    assert got[name] is not None and got[name].astimezone(timezone.utc) == expected, (name, got[name])
assert got["junk"] is None, got["junk"]
print("OK: all three formats -> 2026-11-28 05:00:00 UTC, junk -> NULL")
spark.stop()
