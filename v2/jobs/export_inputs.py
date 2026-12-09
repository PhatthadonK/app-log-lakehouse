"""Export the v2 benchmark inputs from the DuckLake lakehouse to Parquet files.

Reads the lake READ-ONLY, so run it with the Airflow DAG idle:

    python v2/jobs/export_inputs.py

Writes to v2/data/:
  bronze_1x.parquet    bronze.raw_events, one row per Kafka message
  dbt_silver.parquet   silver.events_clean as built by dbt (the reference answer)
  bronze_10x.parquet   bronze_1x copied 10 times (event_id / session_id get a '-k' suffix)
  bronze_50x.parquet   same, 50 times

The copies keep the duplicate pattern (every copy has its own duplicates), so the
dedupe step still has real work to do at every scale.
"""

import os

import duckdb

LAKE_DIR = os.getenv("LAKE_DIR", "lakehouse")
OUT_DIR = os.path.join("v2", "data")
SCALES = [10, 50]


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    con = duckdb.connect()
    con.sql("SET TimeZone = 'UTC'")
    catalog = os.getenv("LAKE_CATALOG", f"{LAKE_DIR}/catalog.ducklake")
    if catalog.startswith("postgres:"):
        con.sql("INSTALL ducklake; INSTALL postgres; LOAD ducklake; LOAD postgres")
    con.sql(f"ATTACH 'ducklake:{catalog}' AS lake (READ_ONLY)")

    # One row per Kafka message. Bronze is at-least-once: if a consumer group is ever reset,
    # the same (partition, offset) is appended again. Keeping the earliest copy makes 1x exactly
    # "one row per message" (a no-op on a clean lake).
    con.sql("""
        CREATE TEMP TABLE bronze AS
        SELECT * FROM lake.bronze.raw_events
        QUALIFY row_number() OVER (
            PARTITION BY kafka_partition, kafka_offset ORDER BY ingest_ts) = 1
    """)
    raw_rows = con.sql("SELECT count(*) FROM lake.bronze.raw_events").fetchone()[0]
    rows = con.sql("SELECT count(*) FROM bronze").fetchone()[0]
    print(f"bronze: {raw_rows:,} rows in the lake -> {rows:,} unique Kafka messages")
    if raw_rows != rows:
        print(f"  WARNING: {raw_rows - rows:,} duplicate (partition, offset) rows dropped from the export")

    con.sql(f"COPY bronze TO '{OUT_DIR}/bronze_1x.parquet' (FORMAT parquet)")
    con.sql(f"COPY (SELECT * FROM lake.silver.events_clean) TO '{OUT_DIR}/dbt_silver.parquet' (FORMAT parquet)")
    print(f"silver (dbt): {con.sql('SELECT count(*) FROM lake.silver.events_clean').fetchone()[0]:,} rows")

    for k in SCALES:
        con.sql(f"""
            COPY (
                SELECT b.* REPLACE (
                    b.event_id   || '-' || g.k AS event_id,
                    b.session_id || '-' || g.k AS session_id)
                FROM bronze b, generate_series(1, {k}) AS g(k)
            ) TO '{OUT_DIR}/bronze_{k}x.parquet' (FORMAT parquet)
        """)
        n = con.sql(f"SELECT count(*) FROM read_parquet('{OUT_DIR}/bronze_{k}x.parquet')").fetchone()[0]
        print(f"bronze_{k}x: {n:,} rows ({n / rows:.0f}x)")


if __name__ == "__main__":
    main()
