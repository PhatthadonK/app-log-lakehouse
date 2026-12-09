r"""Kafka -> Iceberg bronze with Spark Structured Streaming.

    spark-submit --conf spark.jars.ivy=/home/spark/.ivy2       --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0,org.apache.iceberg:iceberg-aws-bundle:1.11.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2       v2/jobs/stream_bronze.py

Set STREAM_MAX_OFFSETS=2000 (docker exec -e ...) to commit many small batches, e.g. to kill-test it.
"""
import os

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType
from silver_spark import build_spark      # with the `rest` catalog from #4

FIELDS = ["event_id", "user_id", "session_id", "event_type", "item_id",
          "price", "device", "country", "event_ts"]
SCHEMA = StructType([StructField(f, StringType()) for f in FIELDS])  # all strings, like DuckLake bronze

spark = build_spark("stream_bronze")
spark.sql("CREATE NAMESPACE IF NOT EXISTS rest.bronze")

# Optional: cap rows per micro-batch (many small batches). Used by the kill test; unset = one batch.
MAX_OFFSETS = os.environ.get("STREAM_MAX_OFFSETS")

kafka = (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", "kafka:19092")    # DOCKER listener
         .option("subscribe", "app_events")
         .option("startingOffsets", "earliest")
         .options(**({"maxOffsetsPerTrigger": MAX_OFFSETS} if MAX_OFFSETS else {}))
         .load())

raw = F.col("value").cast("string")
data = F.from_json(raw, SCHEMA)                                 # NULL when the JSON is invalid
bronze = kafka.select(
    *[data[f].alias(f) for f in FIELDS],
    raw.alias("raw_payload"),
    data.isNull().alias("parse_error"),
    F.col("partition").alias("kafka_partition"),
    F.col("offset").alias("kafka_offset"),
    F.col("timestamp").alias("kafka_timestamp"),
    F.current_timestamp().alias("ingest_ts"),
    F.current_date().alias("ingest_date"),
)

(bronze.writeStream.format("iceberg").outputMode("append")
   .option("checkpointLocation", "v2/checkpoints/stream_bronze")   # git-ignore this folder
   .trigger(availableNow=True)          # drain what's there, then stop: Airflow-friendly
   .toTable("rest.bronze.raw_events")
   .awaitTermination())