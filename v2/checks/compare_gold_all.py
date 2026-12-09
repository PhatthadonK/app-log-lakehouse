"""Row-by-row check of the other 4 gold tables: Iceberg (read through Trino) vs DuckLake (dbt).

    python v2/checks/compare_gold_all.py

Needs the v2 stack up (`docker compose --profile v2 up -d`) and gold built by v2/jobs/gold_spark.py.
Compares against LAKE_CATALOG (default: the local file catalog, built from the same 37,760 events).
Both sides are cast to the same text form first, so only real value differences show up.
Expect 0 rows in both directions for every table.
fct_sessions.device is left out on purpose: it is any_value(device), so the engine may pick any of a session's devices.
"""

import os
import subprocess

import duckdb

OUT = "v2/data"
CATALOG = os.getenv("LAKE_CATALOG", "lakehouse/catalog.ducklake")

# table -> (Trino select list, DuckDB select list); same column names, same text form
TABLES = {
    "dim_date": (
        "date_key, CAST(\"date\" AS varchar) date, day_name, day_of_week, week, "
        "CAST(week_start AS varchar) week_start, month, is_weekend",
        "date_key, CAST(date AS varchar) date, day_name, day_of_week, week, "
        "CAST(week_start AS varchar) week_start, month, is_weekend",
    ),
    "dim_item": (
        "item_key, item_id, category, CAST(list_price AS varchar) list_price, "
        "CAST(first_seen_date AS varchar) first_seen_date",
        "item_key, item_id, category, CAST(list_price AS varchar) list_price, "
        "CAST(first_seen_date AS varchar) first_seen_date",
    ),
    "dim_user": (
        "user_key, user_id, CAST(first_seen_date AS varchar) first_seen_date, country, first_device",
        "user_key, user_id, CAST(first_seen_date AS varchar) first_seen_date, country, first_device",
    ),
    "fct_sessions": (
        "session_id, user_key, CAST(to_unixtime(start_ts) * 1000000 AS bigint) start_us, "
        "CAST(to_unixtime(end_ts) * 1000000 AS bigint) end_us, session_length_us, n_events, "
        "converted, CAST(revenue AS varchar) revenue",
        "session_id, user_key, epoch_us(start_ts) start_us, epoch_us(end_ts) end_us, "
        "datediff('microsecond', start_ts, end_ts) session_length_us, n_events, "
        "converted, CAST(revenue AS varchar) revenue",
    ),
}


def trino_csv(table: str, select: str) -> str:
    path = f"{OUT}/trino_{table}.csv"
    query = f"SELECT {select} FROM iceberg.gold.{table}"
    out = subprocess.run(
        ["docker", "compose", "--profile", "v2", "exec", "-T", "trino", "trino",
         "--execute", query, "--output-format", "CSV_HEADER"],
        capture_output=True, text=True, check=True, encoding="utf-8")
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write(out.stdout)
    return path


def main():
    c = duckdb.connect()
    if CATALOG.startswith("postgres:"):
        c.sql("INSTALL ducklake; INSTALL postgres; LOAD ducklake; LOAD postgres")
    c.sql(f"ATTACH 'ducklake:{CATALOG}' AS lake (READ_ONLY)")

    ok = True
    for table, (trino_sel, duck_sel) in TABLES.items():
        path = trino_csv(table, trino_sel)
        cols = [r[0] for r in c.sql(f"DESCRIBE SELECT {duck_sel} FROM lake.gold.{table}").fetchall()]
        text = ", ".join(f"nullif(cast({x} AS varchar), '') AS {x}" for x in cols)
        # booleans: DuckDB prints true/false like Trino; the CSV has them as text already
        c.sql(f"CREATE OR REPLACE VIEW t AS SELECT {text} FROM read_csv('{path}', header=true, all_varchar=true)")
        c.sql(f"CREATE OR REPLACE VIEW d AS SELECT {text} FROM (SELECT {duck_sel} FROM lake.gold.{table})")
        n_t = c.sql("SELECT count(*) FROM t").fetchone()[0]
        n_d = c.sql("SELECT count(*) FROM d").fetchone()[0]
        a = c.sql("SELECT count(*) FROM (SELECT * FROM t EXCEPT ALL SELECT * FROM d)").fetchone()[0]
        b = c.sql("SELECT count(*) FROM (SELECT * FROM d EXCEPT ALL SELECT * FROM t)").fetchone()[0]
        print(f"{table:13} rows trino={n_t:>6} duckdb={n_d:>6}   trino-duckdb={a}  duckdb-trino={b}")
        ok = ok and a == 0 and b == 0 and n_t == n_d

    print("ALL MATCH" if ok else "DIFFERENCES FOUND")


if __name__ == "__main__":
    main()
