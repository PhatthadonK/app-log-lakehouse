"""Benchmark: the same silver cleaning in DuckDB and in PySpark, same file in, Parquet out.

Three modes:

  run     one engine, one scale. Runs INSIDE the spark container:
            python3 v2/benchmark/benchmark.py run --engine duckdb --scale 10
            spark-submit v2/benchmark/benchmark.py run --engine spark --scale 10
  verify  prints the row count of a written output (inside the container)
  all     the driver, run on the HOST (stdlib only). For every engine x scale it starts
          fresh containers with `docker compose run --rm`, 3 times each, and records
            * wall-clock seconds of the whole engine process (JVM / interpreter start-up included,
              container start-up excluded: it is measured inside the container)
            * peak memory = /sys/fs/cgroup/memory.peak of that container (includes Spark's
              JVM and the OS page cache for the Parquet it reads and writes: same for both engines)
          and writes the medians to v2/benchmark/results.json and v2/benchmark/results.md.

Both engines get the same resources: 4 CPUs and 8 GB (docker-compose.yml), DuckDB threads=4 and
memory_limit=4GB, Spark local[4] and driver memory 4g.
"""

import argparse
import json
import os
import shutil
import statistics
import subprocess
import sys
import time

DATA_DIR = "v2/data"
OUT_DIR = f"{DATA_DIR}/out"
SQL_FILE = "v2/benchmark/silver_duckdb.sql"
THREADS = 4
SCALES = [1, 10, 50]
ENGINES = ["duckdb", "spark"]


def input_path(scale: int) -> str:
    return f"{DATA_DIR}/bronze_{scale}x.parquet"


def output_path(engine: str, scale: int) -> str:
    # DuckDB writes one file; Spark writes a directory of part files
    return f"{OUT_DIR}/{engine}_{scale}x.parquet"


# ---------------------------------------------------------------------------
# run: one engine, one scale (inside the container)
# ---------------------------------------------------------------------------
def run_duckdb(scale: int):
    import duckdb

    out = output_path("duckdb", scale)
    if os.path.exists(out):
        os.remove(out)
    con = duckdb.connect()
    con.sql(f"SET threads = {THREADS}")
    con.sql("SET memory_limit = '4GB'")
    con.sql("SET TimeZone = 'UTC'")
    con.sql(f"CREATE VIEW bronze_input AS SELECT * FROM read_parquet('{input_path(scale)}')")
    with open(SQL_FILE, encoding="utf-8") as f:
        query = f.read()
    con.sql(f"COPY ({query}) TO '{out}' (FORMAT parquet)")


def run_spark(scale: int):
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))
    from silver_spark import build_spark, to_silver

    out = output_path("spark", scale)
    shutil.rmtree(out, ignore_errors=True)
    spark = build_spark("benchmark", with_iceberg=False, cores=THREADS, driver_memory="4g")
    to_silver(spark.read.parquet(input_path(scale))).write.mode("overwrite").parquet(out)
    spark.stop()


def verify(engine: str, scale: int) -> int:
    import duckdb

    out = output_path(engine, scale)
    pattern = out if os.path.isfile(out) else f"{out}/*.parquet"
    return duckdb.sql(f"SELECT count(*) FROM read_parquet('{pattern}')").fetchone()[0]


# ---------------------------------------------------------------------------
# all: the driver (on the host)
# ---------------------------------------------------------------------------
# Runs in the container: time the engine process, then read the cgroup's peak memory.
# Spark scripts need spark-submit (plain python3 has no pyspark); DuckDB uses python3.
WRAPPER = r"""
START=$(date +%s%N)
{cmd} > /dev/null 2>&1
CODE=$?
END=$(date +%s%N)
echo "BENCH {{\"exit\": $CODE, \"wall_ns\": $((END - START)), \"peak_bytes\": $(cat /sys/fs/cgroup/memory.peak)}}"
"""


def container(shell: str, timeout: int = 3600) -> str:
    result = subprocess.run(
        ["docker", "compose", "--profile", "v2", "run", "--rm", "-T", "spark", "bash", "-c", shell],
        capture_output=True, text=True, timeout=timeout,
    )
    return result.stdout + result.stderr


def one_run(engine: str, scale: int) -> dict:
    if engine == "duckdb":
        cmd = f"python3 v2/benchmark/benchmark.py run --engine duckdb --scale {scale}"
    else:
        cmd = f"/opt/spark/bin/spark-submit v2/benchmark/benchmark.py run --engine spark --scale {scale}"
    output = container(WRAPPER.format(cmd=cmd))
    for line in output.splitlines():
        if line.startswith("BENCH "):
            raw = json.loads(line[6:])
            if raw["exit"] != 0:
                raise RuntimeError(f"{engine} {scale}x failed (exit {raw['exit']})")
            return {"seconds": raw["wall_ns"] / 1e9, "peak_mb": raw["peak_bytes"] / 1e6}
    raise RuntimeError(f"no BENCH line from {engine} {scale}x:\n{output[-800:]}")


def drive(repeats: int, scales: list[int], engines: list[str]):
    results = []
    for scale in scales:
        for engine in engines:
            runs = []
            for i in range(repeats):
                r = one_run(engine, scale)
                runs.append(r)
                print(f"{engine:7s} {scale:3d}x run {i + 1}/{repeats}: {r['seconds']:7.1f} s  {r['peak_mb']:7.0f} MB", flush=True)
            out = container(f"python3 v2/benchmark/benchmark.py verify --engine {engine} --scale {scale}")
            rows = int(next(line for line in reversed(out.splitlines()) if line.strip().isdigit()))
            results.append({
                "engine": engine, "scale": scale, "output_rows": rows,
                "seconds": statistics.median(r["seconds"] for r in runs),
                "peak_mb": statistics.median(r["peak_mb"] for r in runs),
                "all_seconds": [round(r["seconds"], 2) for r in runs],
            })
    return results


def write_results(results: list[dict]):
    with open("v2/benchmark/results.json", "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)
    by = {(r["engine"], r["scale"]): r for r in results}
    lines = ["| Input rows | Silver rows out | DuckDB (s) | Spark (s) | DuckDB peak MB | Spark peak MB |",
             "|---:|---:|---:|---:|---:|---:|"]
    for scale in sorted({r["scale"] for r in results}):
        d, s = by.get(("duckdb", scale)), by.get(("spark", scale))
        if d and s:
            lines.append(f"| {37760 * scale:,} | {d['output_rows']:,} | {d['seconds']:.1f} | {s['seconds']:.1f} "
                         f"| {d['peak_mb']:,.0f} | {s['peak_mb']:,.0f} |")
    with open("v2/benchmark/results.md", "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print("\n" + "\n".join(lines))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="mode", required=True)
    for name in ("run", "verify"):
        p = sub.add_parser(name)
        p.add_argument("--engine", choices=ENGINES, required=True)
        p.add_argument("--scale", type=int, required=True)
    p = sub.add_parser("all")
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--scales", type=int, nargs="+", default=SCALES)
    p.add_argument("--engines", nargs="+", default=ENGINES, choices=ENGINES)
    args = parser.parse_args()

    if args.mode == "run":
        os.makedirs(OUT_DIR, exist_ok=True)
        (run_duckdb if args.engine == "duckdb" else run_spark)(args.scale)
    elif args.mode == "verify":
        print(verify(args.engine, args.scale))
    else:
        write_results(drive(args.repeats, args.scales, args.engines))


if __name__ == "__main__":
    main()
