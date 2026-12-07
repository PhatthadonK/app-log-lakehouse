"""App Log Lakehouse: Kafka -> bronze -> freshness check -> dbt silver -> dbt gold, once per day."""

import os
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

# Paths inside the Airflow container (overridable with env vars for local testing)
PROJECT_DIR = os.getenv("PROJECT_DIR", "/opt/project")
PROJECT_BIN = os.getenv(
    "PROJECT_BIN", "/opt/project-venv/bin"
)  # separate venv: dbt + pyducklake

TASK_ENV = {
    "DBT_PROJECT_DIR": "dbt",
    "DBT_PROFILES_DIR": "dbt",
    "KAFKA_BOOTSTRAP": os.getenv("KAFKA_BOOTSTRAP", "kafka:19092"),
}

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="app_log_pipeline",
    description="Kafka -> DuckLake bronze -> freshness -> dbt silver (per date) -> dbt gold",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 28, tz="UTC"),
    catchup=False,  # don't auto-run every missed day; use `airflow backfill create` on purpose
    max_active_runs=1,  # DuckLake catalog is one DuckDB file: only one writer at a time
    default_args=default_args,
    tags=["app-log-lakehouse"],
) as dag:

    ingest = BashOperator(
        task_id="ingest_kafka_to_bronze",
        bash_command=f"{PROJECT_BIN}/python ingestion/consume_to_bronze.py --exit-when-idle 15",
        cwd=PROJECT_DIR,
        env=TASK_ENV,
        append_env=True,
    )

    # Runs after ingest: ingest_ts is load time, so a stale source means nothing new arrived
    # (warn after 24 h, fail after 48 h; thresholds live in dbt/models/sources.yml)
    freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"{PROJECT_BIN}/dbt source freshness",
        cwd=PROJECT_DIR,
        env=TASK_ENV,
        append_env=True,
    )

    # Airflow 3: runs triggered without a logical date (CLI/API) have no `ds`, so fall back to run_after
    dbt_silver = BashOperator(
        task_id="dbt_build_silver",
        bash_command=(
            f"{PROJECT_BIN}/dbt build --select silver "
            "--vars '{run_date: \"{{ ds | default(dag_run.run_after.strftime('%Y-%m-%d')) }}\"}'"
        ),
        cwd=PROJECT_DIR,
        env=TASK_ENV,
        append_env=True,
    )

    dbt_gold = BashOperator(
        task_id="dbt_build_gold",
        # `items` is the dim_item seed: `--select gold` alone would not build it on a fresh lake
        bash_command=f"{PROJECT_BIN}/dbt build --select items gold",
        cwd=PROJECT_DIR,
        env=TASK_ENV,
        append_env=True,
    )

    ingest >> freshness >> dbt_silver >> dbt_gold
