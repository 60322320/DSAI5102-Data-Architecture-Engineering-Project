"""Warehouse performance evidence: why the warehouse is designed the way it is.

Runs three experiments on the loaded data and writes benchmark/results.md:

1. Partition pruning  - core.fact_hourly_risk is range-partitioned by local_year.
   The same one-year question is asked with and without the partition key; EXPLAIN
   shows how many partitions Postgres actually reads.
2. Materialized views - each dashboard mart is precomputed. The view's own SQL
   (taken from pg_get_viewdef) is run live and compared with reading the stored result.
3. Row vs columnar   - the same full-history aggregate in PostgreSQL (row store) and in
   DuckDB over the gold Parquet files in the lake (column store), plus storage size.

Run (from the repo folder, stack running):
    docker compose exec airflow-scheduler python /opt/project/benchmark/run_benchmark.py
"""
import json
import os
import statistics
import time
from pathlib import Path
from urllib.parse import urlparse

import psycopg2

RUNS = 5
OUT = Path(__file__).resolve().parent / "results.md"
GOLD_LOCAL = Path("/tmp/bench_gold_hourly")


def pg_connect():
    u = urlparse(os.environ["AIRFLOW_CONN_HEATDW"])
    return psycopg2.connect(host=u.hostname, port=u.port or 5432, dbname=u.path.lstrip("/"),
                            user=u.username, password=u.password)


def time_it(fn, runs=RUNS):
    fn()                                   # warm-up run (not counted): fills caches fairly for both sides
    times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        fn()
        times.append((time.perf_counter() - t0) * 1000)
    return statistics.median(times)


def pg_query(cur, sql):
    def run():
        cur.execute(sql)
        return cur.fetchall()
    return run


def partitions_read(cur, sql):
    """Count the distinct partitions that appear in the executed plan."""
    cur.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + sql)
    plan = cur.fetchone()[0]
    found = set()

    def walk(node):
        rel = node.get("Relation Name", "")
        if rel.startswith("fact_hourly_risk_") and not node.get("Subplans Removed"):
            if node.get("Actual Loops", 1) > 0:
                found.add(rel)
        for child in node.get("Plans", []):
            walk(child)
    walk(plan[0]["Plan"])
    return len(found)


def fmt(ms):
    return f"{ms:,.0f} ms" if ms >= 10 else f"{ms:,.1f} ms"


def main():
    conn = pg_connect()
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("SELECT count(*) FROM pg_inherits WHERE inhparent = 'core.fact_hourly_risk'::regclass")
    n_parts = cur.fetchone()[0]
    cur.execute("SELECT count(*) FROM core.fact_hourly_risk")
    n_rows = cur.fetchone()[0]
    results = {"rows": n_rows, "partitions": n_parts}
    lines = ["# Warehouse performance evidence", "",
             f"Data: `core.fact_hourly_risk`, {n_rows:,} hourly rows in {n_parts} yearly partitions. "
             f"Median of {RUNS} runs after one warm-up run, measured from the client.", ""]

    # 1. Partition pruning ---------------------------------------------------------------
    pruned = ("SELECT count(*) FILTER (WHERE stop_work), avg(wbgt_c) FROM core.fact_hourly_risk "
              "WHERE local_year = 2024")
    unpruned = ("SELECT count(*) FILTER (WHERE stop_work), avg(wbgt_c) FROM core.fact_hourly_risk "
                "WHERE ts_utc >= '2023-12-31 21:00' AND ts_utc < '2024-12-31 21:00'")
    p_pruned, p_unpruned = partitions_read(cur, pruned), partitions_read(cur, unpruned)
    t_pruned, t_unpruned = time_it(pg_query(cur, pruned)), time_it(pg_query(cur, unpruned))
    results["partition_pruning"] = dict(partitions_with_key=p_pruned, partitions_without_key=p_unpruned,
                                        ms_with_key=t_pruned, ms_without_key=t_unpruned)
    lines += ["## 1. Partition pruning (one year of data)", "",
              "| Query filter | Partitions read | Time |", "|---|---|---|",
              f"| `local_year = 2024` (partition key) | {p_pruned} of {n_parts} | {fmt(t_pruned)} |",
              f"| same year by timestamp range (no partition key) | {p_unpruned} of {n_parts} | {fmt(t_unpruned)} |",
              "", f"Filtering on the partition key is **{t_unpruned / t_pruned:,.1f}× faster**: Postgres skips "
              "every other year's table instead of checking all of them.", ""]

    # 2. Materialized views vs live SQL --------------------------------------------------
    lines += ["## 2. Materialized views vs computing live", "",
              "| Dashboard mart | Live (view SQL run now) | Precomputed view | Speed-up |", "|---|---|---|---|"]
    results["materialized_views"] = {}
    for mv in ["mv_coverage_gap_yearly", "mv_hour_month_profile", "mv_rule_comparison", "mv_decade_shift"]:
        cur.execute("SELECT pg_get_viewdef(%s::regclass, true)", (f"marts.{mv}",))
        live_sql = cur.fetchone()[0].rstrip().rstrip(";")
        t_live = time_it(pg_query(cur, live_sql), runs=3)
        t_mv = time_it(pg_query(cur, f"SELECT * FROM marts.{mv}"))
        results["materialized_views"][mv] = dict(ms_live=t_live, ms_view=t_mv)
        lines.append(f"| `{mv}` | {fmt(t_live)} | {fmt(t_mv)} | {t_live / t_mv:,.0f}× |")
    lines += ["", "The views are refreshed once per pipeline run, so Power BI and analysts read "
              "small precomputed tables instead of re-aggregating millions of rows.", ""]

    # 3. Row store vs column store -------------------------------------------------------
    agg_pg = ("SELECT local_year, count(*) FILTER (WHERE stop_work) AS stop_hours, avg(wbgt_c) AS mean_wbgt "
              "FROM core.fact_hourly_risk GROUP BY local_year ORDER BY local_year")
    t_pg = time_it(pg_query(cur, agg_pg), runs=3)
    cur.execute("SELECT sum(pg_total_relation_size(inhrelid)) FROM pg_inherits "
                "WHERE inhparent = 'core.fact_hourly_risk'::regclass")
    pg_bytes = int(cur.fetchone()[0])
    lines += ["## 3. Row store (PostgreSQL) vs column store (DuckDB on gold Parquet)", "",
              "Query: stop-work hours and mean WBGT per year over the full hourly history.", ""]
    try:
        import duckdb
        from ingestion.lake import s3_client
        bucket = os.environ.get("LAKE_BUCKET", "heat-lake")
        s3 = s3_client()
        pq_bytes = 0
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix="gold/hourly_risk/"):
            for obj in page.get("Contents", []):
                if not obj["Key"].endswith(".parquet"):
                    continue
                pq_bytes += obj["Size"]
                dest = GOLD_LOCAL / obj["Key"].split("gold/hourly_risk/", 1)[1]
                if not dest.exists() or dest.stat().st_size != obj["Size"]:
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    s3.download_file(bucket, obj["Key"], str(dest))
        con = duckdb.connect()
        src = f"read_parquet('{GOLD_LOCAL}/**/*.parquet', hive_partitioning = true)"
        cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()}
        year_col = "local_year" if "local_year" in cols else "year"
        agg_duck = (f"SELECT {year_col}, count(*) FILTER (WHERE stop_work) AS stop_hours, avg(wbgt_c) AS mean_wbgt "
                    f"FROM {src} GROUP BY 1 ORDER BY 1")
        t_duck = time_it(lambda: con.execute(agg_duck).fetchall(), runs=3)
        results["row_vs_columnar"] = dict(ms_postgres=t_pg, ms_duckdb=t_duck, bytes_postgres=pg_bytes,
                                          bytes_parquet=pq_bytes)
        lines += ["| Engine | Storage | Size on disk | Time |", "|---|---|---|---|",
                  f"| PostgreSQL | row store (+ indexes) | {pg_bytes / 1e9:,.2f} GB | {fmt(t_pg)} |",
                  f"| DuckDB | Parquet column store | {pq_bytes / 1e9:,.2f} GB | {fmt(t_duck)} |", "",
                  f"The column store answers this scan-and-aggregate question **{t_pg / t_duck:,.0f}× faster** "
                  f"from **{pg_bytes / pq_bytes:,.0f}× less storage**, because it reads only the 3 columns the "
                  "query needs and they are compressed.", "",
                  "**Why the warehouse is still PostgreSQL:** the dashboard never scans raw hours. It reads "
                  "small materialized views (section 2), and Postgres adds what DuckDB lacks for this role: "
                  "concurrent users, read-only roles, primary/foreign keys, upserts for idempotent loads, and "
                  "a server Power BI connects to directly. Columnar storage is used where it helps, in the "
                  "lake (Parquet), which Spark scans for the heavy transformations."]
    except ImportError:
        results["row_vs_columnar"] = dict(ms_postgres=t_pg, bytes_postgres=pg_bytes)
        lines += [f"PostgreSQL: {fmt(t_pg)} ({pg_bytes / 1e9:,.2f} GB). DuckDB is not installed in this "
                  "image; rebuild with `docker compose up -d --build` to include it."]

    OUT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    (OUT.with_suffix(".json")).write_text(json.dumps(results, indent=2), encoding="utf-8")
    print("\n".join(lines))
    print(f"\nSaved {OUT}")


if __name__ == "__main__":
    main()
