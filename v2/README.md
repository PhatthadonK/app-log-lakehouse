# v2: Spark + Iceberg version

Everything here runs from the **repo root** (the Spark container's working directory is `/opt/project`). Start the services with `docker compose --profile v2 up -d`. The full commands, the S3 bucket step and the results are in the [main README](../README.md#-v2-spark-iceberg-and-streaming).

## Folders

| Folder | What is in it | Run it when |
|---|---|---|
| `jobs/` | The pipeline code: `export_inputs.py` (lake → Parquet), `silver_spark.py` (silver, also holds `build_spark()`), `gold_spark.py` (gold → Iceberg on S3), `stream_bronze.py` (Kafka → Iceberg bronze) | Building the Iceberg side |
| `checks/` | Proofs against DuckLake / dbt: `compare.py` (silver), `compare_gold.py` (`fact_events`), `compare_gold_all.py` (other 4 gold tables), `test_parse_event_ts.py` (timestamp formats) | After the jobs, to confirm 0 rows differ |
| `benchmark/` | `benchmark.py`, `silver_duckdb.sql`, `results.json`, `results.md`: DuckDB vs Spark runtime and memory | Re-measuring the benchmark |
| `demos/` | `iceberg_time_travel.py`, `tz_trap_demo.py`, `smoke.py`: small standalone examples | Learning or debugging |
| `trino/` | `iceberg.properties`, mounted into the Trino container | Not run directly |

Generated and git-ignored: `data/` (Parquet inputs, outputs, Trino CSV exports), `warehouse/` (local Iceberg catalog), `checkpoints/` (streaming offsets). `Dockerfile` builds the Spark + DuckDB image.

## Run order

```bash
python v2/jobs/export_inputs.py                 # needs LAKE_CATALOG and the lake built by Airflow
$SPARK v2/jobs/silver_spark.py                  # silver in Spark
$SPARK v2/jobs/gold_spark.py                    # gold in Spark SQL -> Iceberg on S3
$SPARK v2/jobs/stream_bronze.py                 # Kafka -> Iceberg bronze (checkpointed)
python v2/checks/compare_gold_all.py            # Trino vs DuckLake, 4 tables
```

`$SPARK` is the `docker exec spark /opt/spark/bin/spark-submit ... --packages ...` command defined in the main README. The `--packages` and `spark.jars.ivy` flags are required.

## Imports

`spark-submit` only adds the script's own folder to `sys.path`. Scripts outside `jobs/` that need `silver_spark` add `../jobs` to the path themselves (one line at the top of the file).
