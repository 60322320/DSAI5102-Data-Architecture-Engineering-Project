"""Gold (lake) -> PostgreSQL staging, via Spark JDBC.

Staging tables are scratch tables replaced on every run (TRUNCATE + insert, so their
grants survive). The SQL steps that follow merge staging into the core star schema
with delete+insert scoped to exactly the staged slice: re-runs never duplicate rows.
"""
import argparse
import json
import os
from pathlib import Path

from pyspark.sql import functions as F

from spark.audit_pg import write_audit
from spark.common import get_spark, jdbc_props, lake_path

SEEDS = Path(os.environ.get("PROJECT_HOME", "/opt/project")) / "seeds"
URL = "jdbc:postgresql://postgres:5432/heatdw?reWriteBatchedInserts=true"


def to_pg(df, table):
    (df.write.mode("overwrite").option("truncate", "true").option("batchsize", 20000)
       .jdbc(URL, table, properties=jdbc_props()))


def ids_filter(df, point_ids):
    if point_ids.strip().upper() == "ALL":
        return df
    ids = [p.strip().upper() for p in point_ids.split(",") if p.strip()]
    return df.filter(F.upper("point_id").isin(ids))


def load_reference(spark):
    loc = spark.read.option("header", True).option("inferSchema", True).csv(lake_path("silver", "reference", "locations.csv"))
    to_pg(loc, "staging.locations")
    for name in ("ref_rules", "ref_risk_levels"):
        df = spark.read.option("header", True).option("inferSchema", True).csv(f"file://{SEEDS / (name + '.csv')}")
        to_pg(df, f"staging.{name}")
    return loc.count()


HOURLY_COLS = ["point_id", "year", "ts_utc", "ts_local", "local_date", "local_year", "local_hour", "month",
               "temp_c", "rh_pct", "dewpoint_c", "radiation_wm2", "wind_ms", "qc_ok", "qc_reason",
               "wet_bulb_c", "wbgt_day_c", "wbgt_shade_c", "wbgt_c", "risk_level_key", "stop_work",
               "in_ban_r2007", "in_ban_r2021", "rule_in_force", "in_ban_actual",
               "hazard_outside_ban_r2007", "hazard_outside_ban_r2021", "hazard_outside_ban_actual"]


def run_archive(spark, a):
    n_loc = load_reference(spark)
    hourly = spark.read.parquet(lake_path("gold", "hourly_risk"))
    hourly = ids_filter(hourly, a.point_ids).filter(F.col("year").between(a.start_year, a.end_year))
    hourly = hourly.select(*HOURLY_COLS).repartition(8)
    to_pg(hourly, "staging.hourly_risk")
    daily = spark.read.parquet(lake_path("gold", "daily_risk"))
    daily = ids_filter(daily, a.point_ids).filter(F.col("local_year").between(a.start_year, a.end_year))
    to_pg(daily, "staging.daily_risk")
    return {"locations": n_loc, "hourly_rows": hourly.count(), "daily_rows": daily.count()}


def run_forecast(spark, a):
    n_loc = load_reference(spark)
    f = spark.read.parquet(lake_path("gold", "forecast_risk")).withColumn("issue_date", F.col("issue_date").cast("string"))
    f = f.filter(F.col("issue_date") == a.issue_date)
    cols = [c for c in HOURLY_COLS if c != "year"] + ["issue_date"]
    to_pg(f.select(*cols), "staging.forecast_risk")
    return {"locations": n_loc, "forecast_rows": f.count()}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--source", choices=["archive", "forecast"], required=True)
    p.add_argument("--point-ids", default="ALL")
    p.add_argument("--start-year", type=int, default=1980)
    p.add_argument("--end-year", type=int, default=2100)
    p.add_argument("--issue-date")
    p.add_argument("--run-id", default="manual")
    p.add_argument("--dag-id", default="manual")
    p.add_argument("--logical-date")
    a = p.parse_args()
    spark = get_spark(f"load_warehouse_{a.source}", driver_memory="6g")
    spark.sparkContext.setLogLevel("WARN")
    try:
        stats = run_archive(spark, a) if a.source == "archive" else run_forecast(spark, a)
    finally:
        spark.stop()
    rows = stats.get("hourly_rows", stats.get("forecast_rows"))
    write_audit(a.run_id, a.dag_id, f"spark_load_staging_{a.source}", a.logical_date, rows, rows, 0, detail=stats)
    print(json.dumps(stats))


if __name__ == "__main__":
    main()
