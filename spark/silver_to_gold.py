"""Silver -> gold: WBGT, risk level and heat-stress rule flags, plus daily aggregates.

Per hour (Qatar local time):
  wet_bulb_c, wbgt_day_c, wbgt_shade_c, wbgt_c   (wbgt/formulas.py; daytime formula when sun is up)
  risk_level_key                                 (seeds/ref_risk_levels.csv)
  stop_work        = wbgt_c > 32.1               (legal threshold, seeds/ref_rules.csv)
  in_ban_r2007 / in_ban_r2021                    (each rule's fixed window, evaluated for every year)
  rule_in_force, in_ban_actual                   (the rule actually in force on that date)
  hazard_outside_ban_r2007 / _r2021 / _actual    (stop-work hour NOT covered by the fixed ban)
An hourly value at hh:00 counts as inside a window when start <= hh:00 < end
(2021: 10:00-15:30 -> hours 10..15; 2007: 11:30-15:00 -> hours 12..14).

Daily gold is computed per local calendar day; to keep days that straddle a UTC year
boundary complete, the job reads one extra UTC year on each side and writes only the
requested local years (partitioned by point_id + local_year).
"""
import argparse
import csv
import json
import os
from pathlib import Path

from pyspark.sql import functions as F

from spark.audit_pg import write_audit
from spark.common import get_spark, lake_path
from wbgt.formulas import spark_columns

SEEDS = Path(os.environ.get("PROJECT_HOME", "/opt/project")) / "seeds"


def load_rules():
    rows = list(csv.DictReader((SEEDS / "ref_rules.csv").open(encoding="utf-8")))
    return {r["rule_id"]: r for r in rows}


def load_risk_levels():
    rows = list(csv.DictReader((SEEDS / "ref_risk_levels.csv").open(encoding="utf-8")))
    return sorted(rows, key=lambda r: float(r["lower_c"]), reverse=True)


def _minutes(hhmm: str) -> int:
    h, m = hhmm.split(":")
    return int(h) * 60 + int(m)


def add_gold_columns(df, rules, levels):
    for name, expr in spark_columns().items():
        df = df.withColumn(name, F.when(F.col("qc_ok"), expr))
    # risk level: legal band uses ">" (strictly above 32.1), planning bands use ">="
    level = None
    for lv in levels:
        cond = (F.col("wbgt_c") > float(lv["lower_c"])) if lv["is_legal_threshold"] == "true" \
            else (F.col("wbgt_c") >= float(lv["lower_c"]))
        level = F.when(cond, int(lv["risk_level_key"])) if level is None else level.when(cond, int(lv["risk_level_key"]))
    df = df.withColumn("risk_level_key", level)

    threshold = float(rules["R2021"]["wbgt_stop_threshold_c"])
    df = (df.withColumn("local_date", F.to_date("ts_local"))
            .withColumn("local_year", F.year("ts_local"))
            .withColumn("local_hour", F.hour("ts_local"))
            .withColumn("month", F.month("ts_local"))
            .withColumn("md", F.date_format("ts_local", "MM-dd"))
            .withColumn("minute_of_day", F.col("local_hour") * 60)
            .withColumn("stop_work", F.col("wbgt_c") > threshold))
    for rid, r in rules.items():
        tag = rid.lower()
        in_ban = (F.col("md").between(r["ban_start_md"], r["ban_end_md"])
                  & (F.col("minute_of_day") >= _minutes(r["ban_start_time"]))
                  & (F.col("minute_of_day") < _minutes(r["ban_end_time"])))
        df = df.withColumn(f"in_ban_{tag}", in_ban) \
               .withColumn(f"hazard_outside_ban_{tag}", F.col("stop_work") & ~in_ban)
    df = df.withColumn("rule_in_force",
                       F.when(F.col("local_date") >= F.lit(rules["R2021"]["valid_from"]).cast("date"), "R2021")
                        .when(F.col("local_date") >= F.lit(rules["R2007"]["valid_from"]).cast("date"), "R2007"))
    df = df.withColumn("in_ban_actual", F.when(F.col("rule_in_force") == "R2021", F.col("in_ban_r2021"))
                       .when(F.col("rule_in_force") == "R2007", F.col("in_ban_r2007")).otherwise(F.lit(False)))
    return df.withColumn("hazard_outside_ban_actual", F.col("stop_work") & ~F.col("in_ban_actual")) \
             .drop("md", "minute_of_day")


def daily(df):
    b = lambda c: F.sum(F.col(c).cast("int"))
    return df.groupBy("point_id", "local_date", "local_year").agg(
        F.count("*").alias("hours"),
        F.sum(F.col("qc_ok").cast("int")).alias("valid_hours"),
        F.max("temp_c").alias("max_temp_c"),
        F.max("wbgt_c").alias("max_wbgt_c"),
        F.avg("wbgt_c").alias("mean_wbgt_c"),
        b("stop_work").alias("stop_work_hours"),
        F.sum((F.col("stop_work") & F.col("in_ban_r2021")).cast("int")).alias("stop_work_in_ban_r2021_hours"),
        b("hazard_outside_ban_r2021").alias("hazard_outside_ban_r2021_hours"),
        b("hazard_outside_ban_r2007").alias("hazard_outside_ban_r2007_hours"),
        b("hazard_outside_ban_actual").alias("hazard_outside_ban_actual_hours"),
    )


def ids_filter(df, point_ids):
    if point_ids.strip().upper() == "ALL":
        return df
    ids = [p.strip().upper() for p in point_ids.split(",") if p.strip()]
    return df.filter(F.upper("point_id").isin(ids))


def run_archive(spark, a, rules, levels):
    silver = spark.read.parquet(lake_path("silver", "archive_hourly"))
    silver = ids_filter(silver, a.point_ids).filter(F.col("year").between(a.start_year - 1, a.end_year + 1))
    gold = add_gold_columns(silver, rules, levels).cache()
    hourly_out = gold.filter(F.col("year").between(a.start_year, a.end_year))
    n_hourly = hourly_out.count()
    hourly_out.repartition("point_id", "year").write.mode("overwrite").partitionBy("point_id", "year").parquet(lake_path("gold", "hourly_risk"))
    d = daily(gold).filter(F.col("local_year").between(a.start_year, a.end_year))
    # a day is complete only with 24 hours; partial edge days (outside loaded data) are flagged
    d = d.withColumn("complete_day", F.col("hours") == 24)
    n_daily = d.count()
    d.repartition("point_id", "local_year").write.mode("overwrite").partitionBy("point_id", "local_year").parquet(lake_path("gold", "daily_risk"))
    stop = gold.filter(F.col("year").between(a.start_year, a.end_year)).agg(
        F.sum(F.col("stop_work").cast("int")).alias("s"),
        F.sum(F.col("hazard_outside_ban_r2021").cast("int")).alias("o"),
        F.sum((~F.col("qc_ok")).cast("int")).alias("q")).first()
    return {"rows_in": n_hourly, "rows_out": n_hourly, "daily_rows": n_daily, "qc_excluded": stop["q"],
            "stop_work_hours": stop["s"], "stop_work_outside_ban_r2021": stop["o"]}


def run_forecast(spark, a, rules, levels):
    silver = spark.read.parquet(lake_path("silver", "forecast_hourly"))
    silver = silver.withColumn("issue_date", F.col("issue_date").cast("string"))
    silver = ids_filter(silver.filter(F.col("issue_date") == a.issue_date), a.point_ids)
    gold = add_gold_columns(silver, rules, levels)
    n = gold.count()
    gold.repartition("issue_date", "point_id").write.mode("overwrite").partitionBy("issue_date", "point_id").parquet(lake_path("gold", "forecast_risk"))
    s = gold.agg(F.sum(F.col("stop_work").cast("int")).alias("s")).first()["s"]
    return {"rows_in": n, "rows_out": n, "forecast_stop_work_hours": s, "qc_excluded": 0}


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
    rules, levels = load_rules(), load_risk_levels()
    spark = get_spark(f"silver_to_gold_{a.source}", driver_memory="6g")
    spark.sparkContext.setLogLevel("WARN")
    try:
        stats = run_archive(spark, a, rules, levels) if a.source == "archive" else run_forecast(spark, a, rules, levels)
    finally:
        spark.stop()
    write_audit(a.run_id, a.dag_id, f"spark_silver_to_gold_{a.source}", a.logical_date,
                stats["rows_in"], stats["rows_out"], stats.get("qc_excluded", 0), detail=stats)
    print(json.dumps(stats))


if __name__ == "__main__":
    main()
