"""Smoke test: Spark can read the exported bronze Parquet and the Iceberg runtime loads.

    spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0 v2/demos/smoke.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))  # silver_spark lives in v2/jobs
from silver_spark import build_spark

spark = build_spark("smoke")
n = spark.read.parquet("v2/data/bronze_1x.parquet").count()
print(f"bronze_1x.parquet rows: {n:,}")
print("iceberg catalog:", spark.conf.get("spark.sql.catalog.v2"))
spark.stop()
