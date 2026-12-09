"""Silver layer in PySpark: the same cleaning as dbt/models/silver/events_clean.sql.

    spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0 \
        v2/jobs/silver_spark.py [--input v2/data/bronze_1x.parquet]

Writes an Iceberg table v2.silver.events_clean (Hadoop catalog under v2/warehouse).

Two traps this file avoids (both are silent or loud depending on the setting):
  * Spark 4 runs in ANSI mode: a plain cast raises an error on bad input.
    -> use try_cast / try_to_timestamp, which return NULL like DuckDB's try_cast.
  * Without spark.sql.session.timeZone=UTC, 'YYYY/MM/DD HH:MM:SS' is read in the machine's
    time zone and shifts by hours (the same bug fixed in the dbt model).

Iceberg has no interval type, so dbt's `ingest_delay` (an INTERVAL) is stored as
`ingest_delay_us`, a bigint number of microseconds.
"""

import argparse

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

WAREHOUSE = "v2/warehouse"
DEFAULT_INPUT = "v2/data/bronze_1x.parquet"
TARGET_TABLE = "v2.silver.events_clean"

# Same column order as dbt silver, with ingest_delay -> ingest_delay_us
SILVER_COLUMNS = [
    "event_id",
    "user_id",
    "is_user_missing",
    "session_id",
    "event_type",
    "item_id",
    "price",
    "device",
    "country",
    "event_ts",
    "event_date",
    "kafka_timestamp",
    "ingest_ts",
    "ingest_delay_us",
    "kafka_partition",
    "kafka_offset",
]


def build_spark(
    app_name: str = "silver_spark",
    with_iceberg: bool = True,
    cores: int = 4,
    driver_memory: str = "4g",
) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(f"local[{cores}]")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.shuffle.partitions", "8"
        )  # default 200 is far too many for this size
        # INT96 (the old default) is read back as a naive timestamp by DuckDB; write real microseconds
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.ui.enabled", "false")
    )
    if with_iceberg:
        builder = (
            builder.config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            # local file catalog (benchmark, time travel): unchanged
            .config("spark.sql.catalog.v2", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.v2.type", "hadoop")
            .config("spark.sql.catalog.v2.warehouse", WAREHOUSE)
            # REST catalog + S3 (RustFS): new
            .config("spark.sql.catalog.rest", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.rest.type", "rest")
            .config("spark.sql.catalog.rest.uri", "http://iceberg-rest:8181")
            .config("spark.sql.catalog.rest.warehouse", "s3://lake/warehouse")
            .config(
                "spark.sql.catalog.rest.io-impl", "org.apache.iceberg.aws.s3.S3FileIO"
            )
            .config("spark.sql.catalog.rest.s3.endpoint", "http://s3:9000")
            .config("spark.sql.catalog.rest.s3.path-style-access", "true")
            .config(
                "spark.jars.packages",
                "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0,"
                "org.apache.iceberg:iceberg-aws-bundle:1.11.0",
            )
        )
    return builder.getOrCreate()


def parse_event_ts(col: Column) -> Column:
    """Detect the format first, then parse (same three branches, same order, as the dbt model)."""
    c = F.col(col) if isinstance(col, str) else col
    return (
        F.when(
            c.rlike(r"^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}$"),
            F.try_to_timestamp(c, F.lit("yyyy/MM/dd HH:mm:ss")),
        )  # no zone: written in UTC
        .when(
            c.rlike(r"^[0-9]+$"), F.timestamp_seconds(c.try_cast("bigint"))
        )  # epoch seconds
        .otherwise(c.try_cast("timestamp"))  # ISO 8601 with offset
    )


def to_silver(bronze: DataFrame) -> DataFrame:
    parsed = (
        bronze.where(~F.coalesce(F.col("parse_error"), F.lit(False)))
        .withColumn("event_ts_parsed", parse_event_ts(F.col("event_ts")))
        .where(F.col("event_ts_parsed").isNotNull())
    )
    # keep the first copy of each event_id: lowest partition, then lowest offset
    first_copy = Window.partitionBy("event_id").orderBy(
        "kafka_partition", "kafka_offset"
    )
    deduped = parsed.withColumn("_rn", F.row_number().over(first_copy)).where(
        F.col("_rn") == 1
    )
    return deduped.select(
        "event_id",
        "user_id",
        F.col("user_id").isNull().alias("is_user_missing"),
        "session_id",
        F.lower(F.trim("event_type")).alias("event_type"),
        "item_id",
        F.col("price").try_cast("decimal(10,2)").alias("price"),
        F.lower(F.trim("device")).alias("device"),
        F.upper(F.trim("country")).alias("country"),
        F.col("event_ts_parsed").alias("event_ts"),
        F.col("event_ts_parsed").cast("date").alias("event_date"),
        "kafka_timestamp",
        "ingest_ts",
        # microseconds between event time and load time (dbt: ingest_ts - event_ts as an interval)
        (F.unix_micros("ingest_ts") - F.unix_micros("event_ts_parsed")).alias(
            "ingest_delay_us"
        ),
        "kafka_partition",
        "kafka_offset",
    )


def main():
    parser = argparse.ArgumentParser(
        description="bronze Parquet -> silver Iceberg table (PySpark)"
    )
    parser.add_argument("--input", default=DEFAULT_INPUT)
    args = parser.parse_args()

    spark = build_spark()
    silver = to_silver(spark.read.parquet(args.input))
    (silver.writeTo(TARGET_TABLE).partitionedBy(F.days("event_ts")).createOrReplace())
    print(f"{TARGET_TABLE}: {spark.table(TARGET_TABLE).count():,} rows")
    spark.stop()


if __name__ == "__main__":
    main()
