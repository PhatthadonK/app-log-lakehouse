# App Log Lakehouse

An end-to-end data pipeline that turns raw application event logs into a trusted, analytics-ready star schema, built on a **medallion lakehouse** (bronze → silver → gold) with **Kafka**, **DuckLake**, **dbt**, and **Airflow**. A second version (v2) rebuilds parts of it on **Spark**, **Iceberg**, **S3** and **Trino**, and proves the results match row for row.

![dbt build](https://github.com/PhatthadonK/app-log-lakehouse/actions/workflows/abt.yml/badge.svg)

> ✅ **Status:** v1 and v2 complete.
> - **v1:** Kafka → DuckLake → dbt → Airflow, running end to end with one trigger.
> - **v2:** silver in PySpark (matches dbt, plus a DuckDB vs Spark benchmark), gold on Iceberg/S3 read through Trino (all 5 tables match DuckLake), Spark Structured Streaming from Kafka into Iceberg (survived two hard kills), and a Postgres catalog for DuckLake.
>
> See [v2](#-v2-spark-iceberg-and-streaming) and the [Roadmap](#-roadmap).

![Architecture](docs/architecture_v1.png)

---

## 📌 Problem

A mobile and web app logs every user action separately: opening the app, searching, viewing an item, adding to cart, checking out, purchasing. The raw logs are messy (duplicates, missing user IDs, late events, inconsistent formats) and analysts can't answer business questions from them directly.

**Goal:** build a pipeline that ingests the raw events, cleans them, and models them into a star schema that answers questions like *"What is our conversion funnel by device?"* and *"How many new users come back?"*

---

## 🏗️ Architecture

### v1: single-node lakehouse

```mermaid
flowchart LR
  A[Event generator<br/>Python] --> B[Kafka<br/>app_events, 3 partitions]
  B --> C[Loader<br/>consume_to_bronze.py]
  C --> D[(Bronze<br/>raw_events)]
  D -.-> K{Freshness check<br/>warn 24 h / fail 48 h}
  D --> E[dbt silver<br/>incremental, per date]
  E --> F[(Silver<br/>events_clean)]
  F --> G[dbt gold<br/>star schema + tests]
  G --> H[(Gold<br/>fact_events, dims, fct_sessions)]
  H --> I[Analyst SQL<br/>5 questions]
  J[Airflow DAG<br/>@daily] -.-> C
  J -.-> K
  J -.-> E
  J -.-> G
```

| Layer | What it holds | Written by |
|---|---|---|
| **Bronze** | Raw events exactly as received (all fields as strings + original JSON + Kafka partition/offset/timestamp). Append-only, never edited. | Python loader via `pyducklake` |
| **Silver** | One row per `event_id`: deduplicated, timestamps parsed from 3 formats into UTC, values standardized, missing users flagged | dbt (incremental, `delete+insert` per `event_date`) |
| **Gold** | Star schema: `fact_events`, `dim_user`, `dim_item`, `dim_date`, plus `fct_sessions` | dbt (tables + data tests) |

All three layers live in a single **DuckLake** catalog (Parquet data files + a SQL metadata catalog), which gives ACID transactions, snapshots, and time travel. The catalog is a local file by default, or Postgres when `LAKE_CATALOG` is set (the Docker setup uses Postgres).

An **Airflow** DAG runs `ingest_kafka_to_bronze → dbt_source_freshness → dbt_build_silver → dbt_build_gold` once a day, with retries. dbt tests run inside each step, so a data-quality failure stops the run before gold.

![Airflow grid](docs/airflow_grid.png)

### v2: Spark, Iceberg, S3 and Trino (optional, `docker compose --profile v2`)

**Data flow.** Both lanes start from the same 37,760 events in Kafka. DuckLake/dbt is the reference; the Iceberg side has to reproduce it. Each dotted line is an `EXCEPT ALL` check in both directions.

```mermaid
flowchart LR
  K["Kafka<br/>37,760 events"]

  subgraph REF["Reference lane: DuckLake + dbt (Postgres catalog)"]
    direction LR
    LB[("Bronze")] -->|dbt| LS[("Silver")] -->|dbt| LG[("Gold<br/>5 tables")]
  end

  subgraph V2["v2 lane: Spark + Iceberg"]
    direction LR
    IB[("Bronze<br/>on S3")]
    IS[("Silver")] -->|"Spark SQL<br/>(gold_spark.py)"| IG[("Gold<br/>5 tables, on S3")]
  end

  K -->|"loader<br/>(consume_to_bronze.py)"| LB
  K -->|"Spark streaming<br/>(stream_bronze.py)"| IB
  LB -->|"export to Parquet,<br/>Spark silver<br/>(export_inputs.py,<br/>silver_spark.py)"| IS

  IB <-.->|"0 rows differ"| LB
  IS <-.->|"0 rows differ<br/>(compare.py)"| LS
  IG <-.->|"read via Trino, 0 rows differ<br/>(compare_gold*.py)"| LG
```

Silver on the Spark side is written to a local Iceberg catalog (`v2/warehouse`). Bronze and gold go to the REST catalog on S3.

**Infrastructure.** Which service holds what:

```mermaid
flowchart TB
  subgraph WRITE["Writers"]
    SP["Spark jobs<br/>stream_bronze, silver_spark, gold_spark"]
  end
  subgraph STORE["Iceberg storage"]
    REST["REST catalog<br/>(which metadata is latest)"]
    S3[("S3 / RustFS, bucket lake<br/>Parquet data + metadata files")]
  end
  subgraph READ["Readers"]
    TR["Trino<br/>used by compare_gold*.py"]
  end
  SP -->|"write tables"| REST
  SP -->|"write files"| S3
  REST -->|"point to latest"| TR
  S3 -->|"read files"| TR
```

### Key design decisions
- **ELT, not ETL:** land raw data first, transform inside the lakehouse. Bronze can always be replayed.
- **Bronze stores strings only:** a malformed value can never break ingestion. Parsing happens in silver.
- **At-least-once delivery:** Kafka offsets are committed only *after* a batch is written to bronze. A crash re-reads the batch instead of losing it, and silver removes the resulting duplicates by `event_id`.
- **Bronze is the source of truth for "where am I":** on every partition assignment the loader seeks to `max(kafka_offset) + 1` already in bronze, so a rewound consumer group cannot load the same events twice.
- **Idempotent, date-based reruns:** silver is an incremental dbt model that rebuilds `run_date − 2 days … run_date` with `delete+insert` on `event_date`. Rerunning or backfilling a date replaces it instead of appending. The 2-day lookback catches late-arriving events. Anything older is picked up by a `--full-refresh`.
- **Format-aware timestamp parsing:** each of the 3 raw formats is detected before parsing (a plain cast silently reads `YYYY/MM/DD` in the machine's local time zone). Verified: 0 mismatches against Kafka's own timestamps.
- **Unknown member:** events with no `user_id` point to `user_key = '-1'` in `dim_user`, so joins never drop facts.
- **Fail loudly:** the loader checks that the topic exists and exits with code 1 on any Kafka error, so Airflow shows a red task instead of a green one that loaded nothing.
- **Reference data as a seed:** the item catalog (category, list price) is a dbt seed exported by the generator, not guessed from events.
- **Concurrency depends on the catalog:** with the file catalog (one DuckDB file) only one process can write, so everything must be serialized. With the Postgres catalog the loader and dbt can run at the same time. The DAG still uses `max_active_runs=1`, because two overlapping silver `delete+insert` runs on the same dates are not safe.
- **Isolated dependencies:** the Airflow image runs project code from a separate virtualenv, so dbt and pyducklake can't conflict with Airflow's own packages.
- **Single-node first:** at this data volume, DuckDB is faster and far lighter than Spark. v2 measures this claim: see [DuckDB vs Spark](#duckdb-vs-spark).

---

## 🧰 Tech stack

| Purpose | Tool | Version |
|---|---|---|
| Language | Python | 3.13 (same version locally and in the Airflow image) |
| Event streaming | Apache Kafka (KRaft mode, no ZooKeeper) | 4.4.0 |
| Kafka client | confluent-kafka | 2.16.2 |
| Lakehouse format | DuckLake via pyducklake | 1.0.19 |
| Query engine | DuckDB | 1.5.6 |
| Columnar data | PyArrow | 26.0.1 |
| Transformation & tests | dbt-core + dbt-duckdb | 1.12.8 / 1.11.1 |
| Orchestration | Apache Airflow (standalone, in Docker) | 3.4.0 |
| DuckLake catalog database | PostgreSQL | 17 |
| CI | GitHub Actions (`dbt build` on every push) | |
| Dashboard | Streamlit | |
| Containers | Docker Compose | v2 |

**v2 (profile `v2`):**

| Purpose | Tool | Version |
|---|---|---|
| Batch + streaming engine | Apache Spark (PySpark) | 4.1.2 |
| Table format | Apache Iceberg (Spark runtime + AWS bundle) | 1.11.0 |
| Iceberg catalog | `apache/iceberg-rest-fixture` (SQLite file) | 1.10.1 |
| Object storage (S3 API) | RustFS | 1.0.7 |
| Query engine over Iceberg | Trino | 484 |
| Kafka source for Spark | `spark-sql-kafka-0-10_2.13` | 4.1.2 |

> ⚠️ `duckdb` is pinned to **1.5.6** because `pyducklake` requires that exact version. Do not upgrade to DuckDB 2.x.
>
> S3 is RustFS because MinIO's container images are no longer published.

---

## 📁 Project structure

```
app-log-lakehouse/
├── docker-compose.yml              # Kafka (KRaft), Kafka UI, Postgres, Airflow; profile v2: S3, Iceberg REST, Trino, Spark
├── .env.example                    # LAKE_PG_PASSWORD, S3_ACCESS_KEY, S3_SECRET_KEY (copy to .env, git-ignored)
├── .github/workflows/abt.yml       # CI: dbt build on every push
├── .dockerignore                   # keeps lakehouse/ and .git/ out of the image build
├── requirements.txt
├── generator/
│   └── produce_events.py           # simulates app events (with dirty data) → Kafka; exports the item catalog
├── ingestion/
│   └── consume_to_bronze.py        # Kafka → bronze.raw_events (DuckLake)
├── ci/
│   └── make_sample_bronze.py       # small bronze table for CI (no Kafka)
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml                # attaches the DuckLake catalog as `lake` (honors LAKE_CATALOG)
│   ├── macros/generate_schema_name.sql
│   ├── seeds/items.csv             # item catalog: item_id, category, price
│   ├── tests/                      # singular test: parsed event_ts vs Kafka timestamp
│   └── models/
│       ├── sources.yml             # bronze.raw_events + freshness thresholds
│       ├── silver/                 # events_clean (incremental) + data tests + unit tests
│       └── gold/                   # dim_date, dim_user, dim_item, fact_events, fct_sessions + tests
├── airflow/
│   ├── Dockerfile                  # apache/airflow:3.4.0 + project venv
│   └── dags/app_log_pipeline.py
├── analysis/
│   └── analyst_questions.sql       # the 5 business questions
├── dashboard/
│   └── app.py                      # Streamlit dashboard over gold
├── notebooks/                      # exploration + time travel demo
├── v2/                             # Spark + Iceberg version (docker compose --profile v2); see v2/README.md
│   ├── Dockerfile                  # spark:4.1.2-python3 + DuckDB 1.5.6 in the same image
│   ├── README.md                   # folder guide + run order
│   ├── jobs/                       # the pipeline code
│   │   ├── export_inputs.py        # lake -> Parquet inputs at 1x / 10x / 50x
│   │   ├── silver_spark.py         # silver in PySpark (+ Iceberg table); build_spark() with the v2 and rest catalogs
│   │   ├── gold_spark.py           # gold in Spark SQL -> Iceberg on S3 (rest.gold.*)
│   │   └── stream_bronze.py        # Kafka -> Iceberg bronze, Structured Streaming with a checkpoint
│   ├── checks/                     # proofs against DuckLake / dbt
│   │   ├── compare.py              # EXCEPT ALL: dbt vs DuckDB vs Spark (silver)
│   │   ├── compare_gold.py         # fact_events: Trino vs DuckLake
│   │   ├── compare_gold_all.py     # the other 4 gold tables: Trino vs DuckLake
│   │   └── test_parse_event_ts.py  # timestamp-format fixture shared with the dbt unit test
│   ├── benchmark/
│   │   ├── benchmark.py            # runtime + peak memory, median of 3
│   │   ├── silver_duckdb.sql       # silver as plain DuckDB SQL (dbt's compiled logic)
│   │   └── results.json / results.md   # benchmark numbers
│   ├── demos/
│   │   ├── iceberg_time_travel.py  # snapshots + VERSION AS OF
│   │   ├── tz_trap_demo.py         # shows the Spark time zone trap
│   │   └── smoke.py                # Spark can read the Parquet and load the Iceberg runtime
│   └── trino/iceberg.properties    # Trino Iceberg connector -> REST catalog + S3
├── docs/                           # architecture + Airflow + dashboard screenshots, v1 review gaps
└── README.md
```

---

## 🧾 Data

### Raw event schema

| Field | Type | Description |
|---|---|---|
| `event_id` | string (UUID) | Unique event ID, used for deduplication |
| `user_id` | string | User who performed the action |
| `session_id` | string | Groups events within one visit |
| `event_type` | string | `app_open`, `search`, `view_item`, `add_to_cart`, `remove_from_cart`, `checkout`, `purchase` |
| `item_id` | string (nullable) | Item involved (item events only) |
| `price` | decimal (nullable) | Purchase price (purchase events only) |
| `device` | string | `ios`, `android`, `web` |
| `country` | string | ISO country code |
| `event_ts` | timestamp | When the action happened |

### Intentional data quality issues

The generator injects realistic problems so the pipeline has real cleaning work to do:

| Issue | Count (7-day backfill) | Handled in silver by |
|---|---|---|
| Duplicate events (same `event_id`) | 736 (1.95%) | `qualify row_number() over (partition by event_id …) = 1` |
| Null `user_id` | 342 | kept and flagged (`is_user_missing`), mapped to the unknown user in gold |
| Late-arriving events | 412 | placed by `event_ts`, caught by the 2-day lookback window |
| Mixed timestamp formats (ISO, `YYYY/MM/DD`, epoch) | 7,383 | format detected first, then parsed to UTC |
| Inconsistent casing in `event_type` | 1,862 | `lower(trim(…))` |

### Gold star schema

| Table | Grain | Columns |
|---|---|---|
| **`fact_events`** | 1 row per event | `event_id`, `user_key`, `item_key`, `date_key`, `session_id`, `event_type`, `device`, `event_ts`, `is_purchase`, `revenue` |
| **`dim_user`** | 1 row per user + 1 unknown | `user_key` (md5), `user_id`, `first_seen_date`, `country`, `first_device` (SCD type 0: first-seen values, never updated) |
| **`dim_item`** | 1 row per catalog item | `item_key` (md5), `item_id`, `category`, `list_price` (from the `items` seed), `first_seen_date` |
| **`dim_date`** | 1 row per day | `date_key` (`YYYYMMDD`), `date`, `day_name`, `day_of_week`, `week`, `week_start`, `month`, `is_weekend` |
| **`fct_sessions`** | 1 row per session | `session_id`, `user_key` (the real user if any event has one), `device`, `start_ts`, `end_ts`, `session_length`, `n_events`, `converted`, `revenue` |

Tests:
- **Data tests (26):** `unique` + `not_null` on every key, `accepted_values` on `event_type`, `device` and `category`, `relationships` from every fact key to its dimension, and a singular test that every parsed `event_ts` matches Kafka's own timestamp (within 1 s).
- **Unit tests (2):** fixed input rows → expected output for `events_clean`. One feeds the same instant in all 3 timestamp formats and expects one UTC value (it fails if the 7-hour bug comes back). The other checks dedupe and value cleanup.

Lineage, generated from dbt's own dependency graph (`target/manifest.json`):

```mermaid
flowchart LR
  raw[(bronze.raw_events<br/>source)] --> events_clean
  items[items<br/>seed] --> dim_item
  events_clean --> dim_date
  events_clean --> dim_item
  events_clean --> dim_user
  events_clean --> fact_events
  fact_events --> fct_sessions
```

---

## ❓ Business questions answered

| # | Question | Finding (synthetic data, seed 42) |
|---|---|---|
| 1 | **DAU / WAU** over time | DAU grows from 70 to 404 as new users sign up during the week |
| 2 | **Conversion funnel** (view → cart → purchase) by device | view→cart ≈ 61–63%, view→purchase ≈ 26–28%. Web converts slightly worse than mobile |
| 3 | **Top 10 items** by revenue per week | ranked with `rank() over (partition by week …)` |
| 4 | **Engagement:** session length and events per session | 5 min 34 s and 6.35 events per session on average, 27.4% of sessions convert |
| 5 | **Retention** of new users (D1 / D3 / D7) | D1 ≈ 80%, measured only on users with a full observation window (right-censoring) |

Queries live in [`analysis/analyst_questions.sql`](analysis/analyst_questions.sql). The same answers are charted in a Streamlit dashboard (`streamlit run dashboard/app.py`, which opens a short connection per query so it never blocks the loader):

![Dashboard](docs/streamlit.png)

---

## 🚀 Getting started

### Prerequisites
- Docker Desktop with Docker Compose v2. v1 needs ≥ 4 GB RAM. With the `v2` profile, the idle stack used about 3.7 GiB (measured), and Spark jobs run in a container capped at 8 GiB, so give Docker ≥ 8 GB, ideally 16 GB.
- Python 3.13
- Internet access on first run (DuckDB downloads the `ducklake` extension once; Spark downloads its jars once)

### 1. Install Python dependencies
```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Create `.env`, then start Kafka, Postgres, Kafka UI and Airflow
```bash
cp .env.example .env     # then set LAKE_PG_PASSWORD (git-ignored; compose will not start Postgres without it)
docker compose up -d --build
docker compose ps                  # wait until kafka is "healthy"
```
- Kafka UI: http://localhost:8080
- Airflow: http://localhost:8081 (no login, local dev only)
- The lake catalog lives in Postgres (`LAKE_CATALOG`, set for Airflow in `docker-compose.yml`). To run dbt, the loader, the dashboard or notebooks from your own machine against the same lake, set it with `host=localhost`:
  `LAKE_CATALOG="postgres:dbname=ducklake host=localhost user=lake password=<LAKE_PG_PASSWORD>"`. Unset, they use the local file catalog `lakehouse/catalog.ducklake`.
- v2 stack (S3 = RustFS, Iceberg REST catalog, Trino, Spark): add `S3_ACCESS_KEY` / `S3_SECRET_KEY` to `.env`, then `docker compose --profile v2 up -d`. The S3 console is on http://localhost:9101 and Trino on http://localhost:8090.

### 3. Create the topic
```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic app_events --partitions 3 --replication-factor 1
```

### 4. Generate 7 days of historical events
```bash
python generator/produce_events.py --mode backfill --days 7 --seed 42
```

### 5. Run the pipeline with Airflow
1. Open http://localhost:8081 → `app_log_pipeline` → toggle it **on**
2. Click **Trigger**: `ingest_kafka_to_bronze → dbt_source_freshness → dbt_build_silver → dbt_build_gold` all turn green

Backfill a date range (one day at a time):
```bash
docker exec -it airflow airflow backfill create --dag-id app_log_pipeline \
  --from-date 2026-11-28 --to-date 2026-12-05 --max-active-runs 1 --reprocess-behavior completed
```

### 6. Check the results
```bash
docker exec -it -w /opt/project -e DBT_PROJECT_DIR=dbt -e DBT_PROFILES_DIR=dbt airflow \
  /opt/project-venv/bin/dbt show --inline \
  'select (select count(*) from lake.bronze.raw_events) as bronze, (select count(*) from lake.silver.events_clean) as silver, (select count(*) from lake.gold.fact_events) as fact'
```
Expected: `37760 | 37024 | 37024`.

Steps 1–6 are the v1 path. The Spark, Iceberg, Trino and streaming steps are in [v2](#run-it).

<details>
<summary>Run the steps by hand instead (without Airflow)</summary>

With the file catalog, stop Airflow first (`docker compose stop airflow`): it allows one writer at a time. With the Postgres catalog this is not needed.

```bash
python ingestion/consume_to_bronze.py --exit-when-idle 15

export DBT_PROJECT_DIR=dbt DBT_PROFILES_DIR=dbt      # PowerShell: $env:DBT_PROJECT_DIR="dbt"; $env:DBT_PROFILES_DIR="dbt"
dbt build                                            # seed + silver + gold + all tests
dbt build --select silver --vars '{run_date: "2026-12-03"}'   # rebuild one date window
dbt docs generate && dbt docs serve                  # lineage graph
```
</details>

<details>
<summary>Optional: stream live events</summary>

```bash
python generator/produce_events.py --mode live --rate 20
```
Then trigger the DAG (or run the loader by hand) to pick them up.
</details>

<details>
<summary>Reset everything</summary>

```bash
docker compose --profile v2 down -v   # all volumes: Kafka data and offsets, Postgres catalog, S3 data, Iceberg catalog, Airflow history
rm -rf lakehouse/ v2/checkpoints/     # PowerShell: Remove-Item -Recurse -Force lakehouse, v2\checkpoints
```
Delete `v2/checkpoints/` together with the Iceberg bronze table: the checkpoint remembers which Kafka offsets were already loaded, so keeping it after deleting the table would skip data. Then start again from step 2.
</details>

---

## 🕰️ Time travel demo

Every write to DuckLake is a commit that creates a new **snapshot**, so any table can be queried as it was in the past:

```sql
SELECT snapshot_id, snapshot_time, changes FROM ducklake_snapshots('lake');
SELECT count(*) FROM lake.silver.events_clean AT (VERSION => 12);   -- silver before the last rebuild
```

Real output from the first run on the file catalog (bronze loaded in 8 batches, one snapshot each):

```text
snapshot_id  snapshot_time        changes
0            2026-12-07 09:45:46  schemas_created: main
1            2026-12-07 09:45:46  schemas_created: bronze
2            2026-12-07 09:45:46  tables_created: bronze.raw_events
3            2026-12-07 09:45:47  tables_inserted_into: 2        <- first load, +5,000 events
...
10           2026-12-07 09:46:03  tables_inserted_into: 2        <- last load, +2,760 events
11           2026-12-07 09:46:23  schemas_created: silver        <- dbt starts

bronze.raw_events AT (VERSION => 3)    5,000 rows
bronze.raw_events AT (VERSION => 6)   20,000 rows
bronze.raw_events AT (VERSION => 10)  37,760 rows
bronze.raw_events (now)               37,760 rows
```

---

## 🔍 How I'd know it broke

| Failure | What catches it | Result |
|---|---|---|
| Kafka down, or topic missing | Loader checks the topic at startup and counts Kafka errors | Ingest task exits 1 → red in Airflow |
| Nothing new arriving (stale data) | `dbt source freshness` on `ingest_ts` | Warn after 24 h, task fails after 48 h |
| Bad or duplicate data | dbt data tests in silver and gold | Silver fails → gold never runs |
| A timestamp format misread again | Unit test + `event_ts` vs Kafka timestamp test | Fails at build, before anything is published |
| Consumer group rewound or restarted from offset 0 | Loader seeks to `max(kafka_offset) + 1` per partition from bronze | `done: 0 events`, bronze unchanged |
| Spark stream killed mid-batch | Checkpoint replays the planned batch; Iceberg commit is atomic | 0 duplicate `(partition, offset)` pairs after restart |

---

## 🧹 Lakehouse maintenance

Every loader flush writes one Parquet file and every dbt rebuild adds snapshots, so files and history pile up. DuckLake has built-in maintenance:

```sql
CALL ducklake_merge_adjacent_files('lake');                                 -- compact small files
CALL ducklake_expire_snapshots('lake', older_than => now() - INTERVAL 7 days); -- drop old history
CALL ducklake_cleanup_old_files('lake', cleanup_all => true);               -- delete files no snapshot needs
```

Merging took `bronze.raw_events` from **8 files to 1** (5.2 MB, same 37,760 rows), and time travel to older snapshots still worked. The trade-off is that expiring snapshots limits how far back time travel can go, so the 7-day retention is a policy choice. These would run as a weekly DAG with the same one-writer rule.

---

## 📊 Results

| Metric | Value |
|---|---|
| Events generated (7-day backfill) | 37,760 |
| Duplicates removed in silver | 736 (1.95%) |
| Timestamp formats normalized | 3 formats, 7,383 non-ISO events, 0 mismatches vs Kafka timestamps |
| Casing fixed | 1,862 events |
| Rows in silver / `fact_events` | 37,024 / 37,024 (no rows lost in joins) |
| dbt models / seeds / tests | 6 / 1 / 26 data tests + 2 unit tests |
| End-to-end Airflow run | ≈ 30 s (ingest ≈ 16 s incl. 15 s idle check, silver ≈ 7 s, gold ≈ 8 s) |
| Crash test (consumer hard-killed mid-batch) | 472 uncommitted events re-read on restart, 0 lost |
| Rerun / backfill of a date | identical row counts, 0 duplicates |
| Loader with missing topic / unreachable broker | exit code 1 (task fails) instead of "0 events, success" |
| Sessions wrongly assigned to the unknown user | 334 sessions mixed known and unknown events; the fix leaves 1 truly anonymous session |
| **v2:** silver in PySpark vs dbt | 0 rows differ in either direction (37,024 rows, 16 columns) |
| **v2:** DuckDB vs Spark runtime | DuckDB 27× faster at 37,760 rows, 9× at 1.9 M rows (one node) |
| **v2:** gold on Iceberg vs DuckLake (via Trino) | all 5 tables, 0 rows differ in either direction |
| **v2:** streaming into Iceberg bronze | 37,760 rows, 37,760 distinct `(partition, offset)`; rerun +0 rows; 0 rows differ from the loader's bronze |
| **v2:** stream killed mid-run (SIGKILL ×2) | resumed from the checkpoint; 150,627 events, 0 duplicate `(partition, offset)` |
| **v2:** Postgres DuckLake catalog | DAG green, 37,760 / 37,024 / 37,024; loader and dbt ran at the same time with no lock error |
| **v2:** rebuild from empty (Kafka, Postgres, S3, Iceberg, checkpoint deleted) | every count and comparison above reproduced |

---

## ⚡ v2: Spark, Iceberg and streaming

v2 answers four questions: does Spark give the same silver as dbt, and when is it worth it; can the gold layer live on Iceberg/S3 and be read by a different engine; can Kafka be streamed into Iceberg safely; and what does a Postgres catalog change for DuckLake. Each part has its own check against the DuckLake/dbt reference.

### DuckDB vs Spark

The same silver cleaning, written twice: as DuckDB SQL (dbt's logic) and as PySpark. Same input file, same output (Parquet), same container with 4 CPUs and 8 GB.

```bash
python v2/jobs/export_inputs.py                                  # lake -> v2/data/*.parquet (1x, 10x, 50x), Airflow idle
docker compose --profile v2 build spark
python v2/benchmark/benchmark.py all --repeats 3                      # driver on the host, runs in fresh containers
```

#### Same results, two engines

`v2/checks/compare.py` reads three outputs and runs `A EXCEPT ALL B` in both directions for each pair, on all 16 columns:

| Pair | Rows only in one side |
|---|---|
| DuckDB SQL vs PySpark | 0 / 0 |
| dbt (in the lakehouse) vs DuckDB SQL | 0 / 0 |
| dbt vs PySpark | 0 / 0 |

All three have 37,024 rows. I checked the check: shifting 5 timestamps by 7 hours makes it report exactly those 5 rows.

The Spark time zone trap is real. With a session time zone of `Asia/Bangkok`, `2026/11/28 05:00:00` is stored as `2026-11-27 22:00 UTC`. So the session is pinned to UTC, and `v2/checks/test_parse_event_ts.py` reuses the dbt unit test fixture (3 formats, same instant).

Other differences from the dbt model:
- **ANSI mode:** Spark 4 raises an error on a bad cast, so the code uses `try_cast` and `try_to_timestamp`.
- **No interval type in Iceberg:** `ingest_delay` becomes `ingest_delay_us` (microseconds) in both engines.
- **INT96 timestamps:** Spark's old default; it writes `TIMESTAMP_MICROS` so DuckDB reads real instants.

#### Benchmark results

Median of 3 runs, each in a fresh container. Runtime is the whole engine process, including JVM or interpreter start-up. Memory is the container's peak (`memory.peak`).

| Input rows | Silver rows out | DuckDB (s) | Spark (s) | DuckDB peak MB | Spark peak MB |
|---:|---:|---:|---:|---:|---:|
| 37,760 | 37,024 | 0.6 | 16.1 | 64 | 903 |
| 377,600 | 370,240 | 0.8 | 18.5 | 271 | 1,138 |
| 1,888,000 | 1,851,200 | 2.5 | 22.0 | 806 | 1,704 |

Per-run numbers are in `v2/benchmark/results.json`.

**What this shows:** DuckDB is faster and lighter at every size I tested. The gap narrows as data grows (27× faster at 1×, 9× at 50×), because Spark's time barely moves (16 → 22 s): most of it is fixed cost for the JVM, planning and task scheduling. DuckDB's time grows with the data (0.6 → 2.5 s). I did not reach a crossover at 1.9 million rows, and I did not measure beyond that.

**Caveats:**
- Spark ran in **local mode on one machine**, not on a cluster. This compares engines on a single node, not Spark's scale-out.
- Peak memory includes the OS page cache for the Parquet files, the same for both engines. It is not heap size.
- The inputs are copies of one 7-day dataset with suffixed IDs, so the shape of the data does not change between sizes.
- DuckDB's 0.6 s at 1× is close to the cost of starting a container process, so the 1× ratio is the least precise.

**When Spark would win:** data that does not fit on one machine, or work that needs to be spread over a cluster (and streaming). At 1.9 million rows, a single DuckDB process used under 1 GB.

### Iceberg on S3, read through Trino

#### Run it
Needs the lake from the Airflow steps above (bronze/silver/gold built) and `S3_ACCESS_KEY` / `S3_SECRET_KEY` in `.env`. Tested from empty: 37,760 / 37,024 / 37,024 in Postgres, then all of the commands below with 0 differing rows. On Windows Git Bash, prefix `docker exec` commands with `MSYS_NO_PATHCONV=1`.
```bash
docker compose --profile v2 up -d                        # + S3 (RustFS), Iceberg REST catalog, Trino, Spark
# one-time: create the bucket (use the keys from .env)
docker run --rm --network app-log-lakehouse_default -e AWS_ACCESS_KEY_ID=<S3_ACCESS_KEY> -e AWS_SECRET_ACCESS_KEY=<S3_SECRET_KEY> -e AWS_REGION=us-east-1   amazon/aws-cli --endpoint-url http://s3:9000 s3 mb s3://lake

# same jars for every Spark job (Kafka connector only needed by stream_bronze.py)
SPARK="docker exec spark /opt/spark/bin/spark-submit --conf spark.jars.ivy=/home/spark/.ivy2   --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0,org.apache.iceberg:iceberg-aws-bundle:1.11.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2"
export LAKE_CATALOG="postgres:dbname=ducklake host=localhost user=lake password=<LAKE_PG_PASSWORD>"
python v2/jobs/export_inputs.py                               # lake -> v2/data/bronze_1x.parquet (silver input)
$SPARK v2/jobs/silver_spark.py                                # silver in Spark -> v2.silver.events_clean
$SPARK v2/jobs/gold_spark.py                                  # gold in Spark SQL -> rest.gold.* (Iceberg on S3)
$SPARK v2/jobs/stream_bronze.py                               # Kafka -> rest.bronze.raw_events (checkpointed; rerun adds 0 rows)
python v2/checks/compare_gold_all.py                            # dim_date, dim_item, dim_user, fct_sessions: Trino vs DuckLake
docker compose --profile v2 exec -T trino trino --execute "SELECT count(*) FROM iceberg.gold.fact_events"
```
`v2/checks/compare_gold.py` checks `fact_events` the same way (export instructions in its docstring). The Spark flags matter: `--packages` must be on the command line (a `spark.jars.packages` setting in code is ignored under `spark-submit`), and `spark.jars.ivy` must point to a writable folder.

#### Gold on Iceberg matches DuckLake
Gold was rebuilt in Spark SQL (`v2/jobs/gold_spark.py`) on an Iceberg REST catalog with S3 storage (RustFS) and read back through Trino. `v2/checks/compare_gold.py` and `v2/checks/compare_gold_all.py` compare it with the dbt/DuckLake gold row by row (`EXCEPT ALL` both ways): **all 5 tables match, 0 differing rows** (`fact_events` 37,024 rows, `fct_sessions` 5,831, `dim_user` 486, `dim_item` 200, `dim_date` 8).

Two intended differences: `session_length` is stored as `session_length_us` (Iceberg has no interval type), and `fct_sessions.device` is left out of the check because it is `any_value()`. Porting the SQL from DuckDB to Spark needed several dialect changes where a silent mismatch could hide, for example `isodow(d)` becomes `weekday(d) + 1` (not `dayofweek`, which counts from Sunday), `arg_min` becomes `min_by`, and an interval becomes a difference of `unix_micros`.

#### DuckLake vs Iceberg (same gold, both built from the same 37,760 events)

| | DuckLake | Iceberg (REST catalog + S3 + Trino) |
|---|---|---|
| Where metadata lives | SQL tables (`ducklake_*`) in a DuckDB file or Postgres; one transaction can span tables | JSON + manifest files next to the data in S3; the REST catalog (SQLite here) only points to the latest one |
| Services to run | none for the file catalog; 1 Postgres container for the shared catalog | S3 (RustFS), REST catalog, Trino, Spark: 4 containers |
| Memory (idle, measured) | DuckDB runs inside the process; Postgres 48 MiB | Trino 1.2 GiB of its 3 GiB limit, REST catalog 234 MiB, S3 45 MiB |
| Setup effort | `pip install` + one compose service | 4 new compose services, a Trino catalog file, Spark catalog settings, and several fixes on the way (host port clash, root-owned volumes, jar cache, S3 path-style access) |
| `fact_events` files / size | 1 Parquet file, 1,954 KB | 2 Parquet files, 1,215 KB (different writer and compression, so not a like-for-like size claim) |
| Snapshots | 32 in the whole lake (one counter for every table) | 1 per table (`createOrReplace` once) |
| Time travel | `SELECT * FROM lake.t AT (VERSION => 12)` | Trino: `SELECT * FROM t FOR VERSION AS OF <snapshot_id>`; Spark: `VERSION AS OF` |
| Multi-engine | DuckDB (+ DuckLake extension) | Spark, Trino, Flink, DuckDB read the same table |

Takeaway: for one node and one team, DuckLake gives the same answers with far less to run. Iceberg's cost buys engine independence: the same tables were written by Spark and read by Trino with no copy.

#### Iceberg time travel

`v2/demos/iceberg_time_travel.py` writes silver as an Iceberg table in two commits (local Hadoop catalog in `v2/warehouse`, git-ignored), then reads the first one back:

| Snapshot | Rows (`VERSION AS OF`) |
|---:|---:|
| 1 (older half of the events) | 18,510 |
| 2 (all events) | 37,024 |

DuckLake stores snapshots as rows in a SQL catalog (`ducklake_snapshots`), so listing and querying history is plain SQL. Iceberg stores them as metadata files next to the data (a metadata JSON plus manifest lists), so any engine can read a table with no database, but history lives in files and is listed through a metadata table (`table.snapshots`).

### Streaming: Kafka → Iceberg bronze

`v2/jobs/stream_bronze.py` reads the `app_events` topic with Spark Structured Streaming and appends to `rest.bronze.raw_events`. It uses the `availableNow` trigger (drain what is in Kafka, then stop) and a checkpoint in `v2/checkpoints/stream_bronze`. The checkpoint is the Spark twin of the loader's "seek to `max(offset) + 1`": it is the offset store, so deleting it re-reads everything.

**Correctness (read through Trino):**
- 37,760 rows with 37,760 distinct `(partition, offset)` pairs.
- A second run added 0 rows.
- 0 rows differ from the Python loader's bronze on 8 columns (`EXCEPT ALL` both ways).
- 400 new events produced later were picked up as exactly +400.

**Kill test.** With `STREAM_MAX_OFFSETS=2000` (many small batches) the container was SIGKILLed mid-run twice: once between batches, and once with a batch planned but not committed. Each restart resumed from the checkpoint, and the planned batch was replayed and committed once. After 150,627 events, every partition runs from offset 0 to Kafka's end offset with 0 duplicate `(partition, offset)` pairs. This test ran on a larger set of events than the 37,760 clean rebuild.

**Known issue:** after replaying a planned batch, Spark 4.1.2 can exit with code 1 and a `NullPointerException` in its Kafka progress reporting (`KafkaMicroBatchStream.metrics`). The data is already committed when this happens, and running the job again finishes the load. I have not reported it upstream.

**Runs as a manual job.** Airflow can't call `spark-submit` in another container without mounting the Docker socket, so streaming is not in the DAG.

### Postgres DuckLake catalog

By default the DuckLake catalog is one DuckDB file, which allows one writer. Setting `LAKE_CATALOG` (for example `postgres:dbname=ducklake host=postgres user=lake password=...`) moves the metadata to a Postgres container; the data files stay in `lakehouse/data/`. The loader, dbt (`dbt/profiles.yml`), the dashboard, the notebooks and the v2 export all read the same variable, and unset means the old file.

- The DAG runs green on it: bronze / silver / gold = 37,760 / 37,024 / 37,024, and a rerun added 0 duplicates.
- The `ducklake_*` metadata tables live in Postgres.
- The loader and `dbt build --select gold` ran at the same time without a lock error. With the file catalog this fails.
- `max_active_runs=1` stays: two overlapping silver `delete+insert` runs on the same dates are still unsafe.
- You cannot move an existing file catalog into Postgres. Start a new catalog and rewind the Kafka consumer group (or let the loader's bronze-offset check handle it).

---

## 🗺️ Roadmap

**v1: single-node lakehouse**
- [x] **Sprint 1:** repo setup, Kafka (KRaft) with Docker Compose, event generator
- [x] **Sprint 2:** Kafka → bronze ingestion in DuckLake, time travel, crash test
- [x] **Sprints 3–4:** silver cleaning + gold star schema with dbt, data tests, 5 questions answered
- [x] **Sprint 5:** Airflow DAG, incremental silver per date, idempotent reruns and backfills
- [x] **Sprint 6:** architecture diagram, results, documentation
- [x] **v1 hardening:** fail-loud loader, freshness check, unit tests, item seed, file compaction (see [docs/v1_gaps.md](docs/v1_gaps.md))

**v2: scale-out version**
- [x] PySpark batch job for silver + benchmark against dbt/DuckDB: [DuckDB vs Spark](#duckdb-vs-spark)
- [x] Rebuild gold on Apache Iceberg (+ S3 + Trino) and compare with DuckLake: all 5 tables match row for row ([details](#gold-on-iceberg-matches-ducklake))
- [x] Spark Structured Streaming from Kafka into Iceberg bronze, with a kill-mid-run test ([details](#streaming-kafka--iceberg-bronze))
- [x] Postgres DuckLake catalog: concurrent loader and dbt without a lock error ([details](#postgres-ducklake-catalog))
- [x] Dashboard (Streamlit): `dashboard/app.py`
- [x] GitHub Actions CI running `dbt build` on every push (green on `main`)

---

## 💡 What I learned

- **Silent bugs are worse than crashes.** Casting `2026/11/28 05:00:00` to a timestamp worked, but DuckDB read it in my laptop's time zone and shifted ~3,700 events by 7 hours. I only caught it by comparing parsed timestamps with Kafka's own timestamps. Now I detect the format first.
- **A dedupe key is only as good as its uniqueness.** My generator reused its random seed in live mode, so two live runs produced the same `event_id`s for different events, and dedupe would have deleted real data. Fixed by giving live mode fresh randomness.
- **A green task is not proof that data arrived.** With the topic missing, my loader printed `done: 0 events` and exited 0, so Airflow showed success. Now it exits 1, and a freshness check catches the quieter case where nothing new arrives.
- **Test the trigger path you'll actually use.** In Airflow 3, a run triggered from the CLI or API has no logical date, so `{{ ds }}` broke the silver task, even though UI triggers had always worked. Templates now fall back to the run's `run_after` date.
- **Order of operations decides delivery guarantees.** Writing to bronze before committing Kafka offsets means a crash re-reads data instead of losing it. I proved it by killing the consumer mid-batch.
- **Same code, different interpreter.** The DAG failed on its first run because the Airflow image runs Python 3.13 and my laptop ran a newer version that evaluates type hints lazily. Pinning one Python version everywhere prevents this.
- **Prove a port with a diff, not by eye.** Moving silver and gold from DuckDB to Spark SQL meant changing functions whose names look alike but behave differently (`isodow` vs `dayofweek`, intervals vs microseconds). `EXCEPT ALL` in both directions on every table is what showed the port was right, and I checked the checker by shifting 5 timestamps and confirming it reported exactly those 5 rows.
- **A test that passes is not proof the test works.** My first kill test was invalid: a diagnostic command I had piped through `head` kept running in the container and finished the load. I redid it and watched the checkpoint folder as well as Trino.
- **Config that works in one tool is ignored in another.** `spark.jars.packages` in code works under `python` but is ignored under `spark-submit`; the jars have to be on the command line. Other setup problems (a host port clash, root-owned volumes, missing S3 keys) came up while bringing v2 up, and I fixed each one in the repo.
- **Know what you measured.** Some figures I first wrote came from an earlier build. After a clean rebuild I re-measured them, and the DuckLake snapshot count changed from 38 to 32.
- **At 100× the data**, the catalog already runs on Postgres. What is left is Kafka partitions and consumers, making gold incremental, running Spark on a cluster instead of one node, and putting streaming under a scheduler.

---

## 👤 Author

**Phatthadon Kamnasak** · Computer Engineering (Digital & Technology), Faculty of Engineering, Chulalongkorn University
