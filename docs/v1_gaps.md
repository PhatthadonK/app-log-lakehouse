# v1 review: gaps and what was done

v1 (Kafka → DuckLake → dbt → Airflow) was reviewed the way an interviewer would read the repo. This page lists every gap found, what changed, and the evidence that it works. Items not fixed are listed with the reason.

**Status key:** ✅ fixed · 📝 documented, accepted for v1 · ⏳ planned

## Summary

| # | Gap | Status | Fix |
|---|---|---|---|
| 1 | Loader "succeeds" when Kafka is broken | ✅ | Topic check at startup, exit code 1 on any Kafka error |
| 2 | No freshness check | ✅ | `dbt source freshness` on `ingest_ts`, new Airflow task |
| 3 | Timestamp fix has no test | ✅ | 2 dbt unit tests + a data test against Kafka timestamps |
| 4 | No CI | ⏳ | GitHub Actions running `dbt build` on sample data (after Dec 13) |
| 5 | Gold rebuilds fully on every run | 📝 | Fine at 37K rows; covered under "At 100×" in the README |
| 6 | Small files and snapshot growth | ✅ | Compaction run and documented, retention policy described |
| 7 | Synthetic data flatters results | 📝 | Stated in the README; real data planned for Project 2 |
| 8 | `dim_item` is thin | ✅ | Item catalog seed: real `category` and `list_price` |
| 9 | `fct_sessions` could assign sessions to the unknown user | ✅ | Prefer the real `user_key` within a session |
| 10 | Repo hygiene | ✅ | Removed a committed log and per-user dbt file; fixed `.dockerignore` |
| 11 | Silver fails for runs triggered from the CLI or API (`ds` undefined in Airflow 3) | ✅ | Fall back to the run's `run_after` date |

## Details

### 1. Fail loudly when Kafka is broken
**Problem:** with the topic missing, the loader printed `done: 0 events` and exited 0, so the Airflow ingest task turned green after loading nothing. This was a silent failure, the same class of bug as the timestamp shift.

**Fix** (`ingestion/consume_to_bronze.py`):
- `check_topic()` asks the broker for topic metadata before subscribing.
- Every Kafka error other than end-of-partition is counted. After the final flush, the script exits with code 1 if there were any.
- Rows read before an error are still written and their offsets committed, so an Airflow retry does not duplicate them.

**Evidence:**

| Scenario | Output | Exit code |
|---|---|---|
| `KAFKA_TOPIC=does_not_exist` | `ERROR: topic 'does_not_exist' is not available: UNKNOWN_TOPIC_OR_PART` | 1 |
| Broker unreachable | `ERROR: cannot reach Kafka at localhost:1: ... Broker transport failure` | 1 |
| Normal run, nothing new | `done: 0 events written to bronze` | 0 |

An idle day is still a success: only errors fail the task. Staleness is caught by #2.

### 2. Freshness check
**Problem:** the checks covered volume and quality, but nothing asked "is the data stale?"

**Fix:**
- `dbt/models/sources.yml` sets `loaded_at_field: ingest_ts`, warns after 24 h and errors after 48 h.
- The DAG has a new task: `ingest_kafka_to_bronze → dbt_source_freshness → dbt_build_silver → dbt_build_gold`.

The task runs *after* ingest, not first. `ingest_ts` is load time, so the check asks "did anything arrive, including in this run?" Run before ingest, it would only measure the previous run.

**Evidence:** current data → `PASS`. With the threshold temporarily set to 1 minute → `WARN`.

### 3. Lock in the timestamp fix
**Problem:** the 7-hour timestamp shift was the project's best bug story, but no test stopped it from coming back.

**Fix:**
- **Unit test `parses_three_timestamp_formats_to_utc`:** the same instant as ISO 8601, `YYYY/MM/DD` and epoch seconds must all parse to `2026-11-28 05:00:00 UTC`. Unparseable and `parse_error` rows are dropped.
- **Unit test `dedupes_by_event_id_and_normalizes_values`:** the earliest offset wins, and casing and whitespace are cleaned. A null `user_id` sets `is_user_missing`.
- **Data test `assert_event_ts_matches_kafka_ts`:** every silver row's parsed `event_ts` must match the Kafka message timestamp within 1 s. This automates the earlier "0 mismatches" check on real data, every build. It needed `kafka_timestamp` carried into `events_clean`.

**Evidence:** both unit tests and the data test pass. To show the test catches the bug, the old plain cast was put back and the session time zone set to `Asia/Bangkok`. The unit test then failed with `2026-11-28 05:00:00+07` (7 hours off), and was restored afterwards.

This also found a wrong comment in `events_clean.sql`: epoch `1764306000` is 2025-11-28, not 2026. It now says `1795842000`.

### 4. CI ⏳
Planned after Dec 13: GitHub Actions that loads a small sample into bronze (no Kafka needed) and runs `dbt build`.

One prerequisite: dbt unit tests read column types from the real source table, so CI must create `bronze.raw_events` first.

### 5. Gold rebuilds fully 📝
Every run rebuilds all gold tables from silver. That's fine at 37K rows. At 100× data, `fact_events` would become incremental, using the same per-date `delete+insert` as silver.

### 6. Small files and snapshots
**Problem:** each loader flush writes one Parquet file and each dbt rebuild adds snapshots. Running continuously, this becomes thousands of small files.

**Fix:** ran `ducklake_merge_adjacent_files` and documented a retention policy in the README ("Lakehouse maintenance").

**Evidence:**
- `bronze.raw_events` went from **8 files to 1** (5.2 MB, 37,760 rows before and after).
- Time travel to snapshot 3 still returned its 5,000 rows.

`ducklake_expire_snapshots` and `ducklake_cleanup_old_files` were *not* run on the demo data, because they would remove the time-travel history the README demonstrates. In production they would run weekly with 7-day retention, under the one-writer rule.

### 7. Synthetic data 📝
Retention close to 100% comes from how the generator picks users. The README says so. Real data comes in Project 2.

### 8. `dim_item` from a seed
**Problem:** `dim_item` had no category, and `list_price = max(price)` came from purchase events only, so items nobody bought had no price.

**Fix:**
- `python generator/produce_events.py --export-items dbt/seeds/items.csv` writes the generator's own item catalog. Same seed, same items.
- `dim_item` now starts from the seed and left-joins `first_seen_date` from events.
- New tests: `not_null` and `accepted_values` on `category`, and `not_null` on `list_price`.
- Q3 in `analysis/analyst_questions.sql` now returns `rank`, `category` and `units`.

**Evidence:** 200 items, 6 categories. Every purchase's revenue equals its item's `list_price` (0 mismatches).

### 9. Sessions assigned to the unknown user
**Problem:** about 1% of events have no `user_id`. `fct_sessions` used `any_value(user_key)`, so a session mixing `'-1'` with the real user could be labeled unknown. 334 sessions had that mix.

**Fix:** `coalesce(max(user_key) filter (where user_key <> '-1'), '-1')`.

**Evidence:** 1 session is now `'-1'`, and it has no known user at all.

### 10. Repo hygiene
- `logs/dbt.log` (a failed `dbt init` traceback with local machine paths) and `dbt/.user.yml` (a per-user dbt ID) are untracked and ignored.
- `airflow/.dockerignore` was never read, because the build context is the repo root. It moved to `/.dockerignore`, so `lakehouse/` and `.git/` stay out of the build.
- In `analysis/analyst_questions.sql`, the Q2, Q4 and Q5 headers now describe what each query returns. Q2 divides with `nullif` guards.
- README:
  - `dim_user` is now called SCD type 0. It keeps first-seen values, which type 1 would overwrite.
  - Sprint numbers now match the commits.

### 11. `ds` undefined for runs triggered from the CLI or API
**Problem:** found during the end-to-end check of the changes above. In Airflow 3, a run triggered with `airflow dags trigger` (or the REST API) has no logical date, so `{{ ds }}` doesn't exist. `dbt_build_silver` failed with `UndefinedError: 'ds' is undefined`. Runs triggered from the UI fill in a logical date, which is why the bug never showed up before.

**Fix** (`airflow/dags/app_log_pipeline.py`): `run_date` is now `{{ ds | default(dag_run.run_after.strftime('%Y-%m-%d')) }}`. Scheduled runs and backfills still use `ds`.

**Evidence:**
- Attempt 1 failed at template rendering.
- Attempt 2, after the fix, passed: `PASS=9`. That's the silver model, 2 unit tests and 6 data tests.
- The whole run then finished 4/4 green: ingest → freshness → silver → gold.

## Still open (manual)
- [ ] Screenshots: `docs/lineage.png` (`dbt docs serve`) and `docs/time_travel.png`. The README has TODO comments where they go.
- [ ] Retake `docs/airflow_grid.png`, which now has 4 tasks.
- [ ] `app_log_lakehouse_data_flow_map.png` in the repo root: move it to `docs/` and link it, or delete it.
- [ ] Fill in the README Author section.
- [ ] Known v2 test-data issues:
  - Backfill `event_id`s depend only on the seed while dates depend on today, so the same seed run on two days collides.
  - Late events are all loaded in the first run, so the 2-day lookback is never exercised.
