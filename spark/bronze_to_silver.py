"""Bronze -> silver: explode raw Open-Meteo JSON into one typed row per point x hour.

Cleaning and validation:
  - parse UTC timestamps, add Qatar local time (UTC+3, no daylight saving)
  - rename to analysis names with units (temp_c, rh_pct, ...)
  - remove duplicate (point, hour) rows
  - range checks -> qc_ok flag + qc_reason (rows are kept and flagged, not silently dropped)
  - completeness check: expected vs actual hours per point-year
Output is partitioned by point_id + year (archive) or issue_date + point_id (forecast) and
written with dynamic partition overwrite, so re-running a slice replaces exactly that slice.
"""
import argparse
import json

from pyspark.sql import functions as F
from pyspark.sql import types as T

from spark.audit_pg import write_audit
from spark.common import get_spark, lake_path

RENAME = {"temperature_2m": "temp_c", "relative_humidity_2m": "rh_pct", "dew_point_2m": "dewpoint_c",
          "shortwave_radiation": "radiation_wm2", "wind_speed_10m": "wind_ms"}
# Explicit schema: no schema inference over hundreds of JSON files, and a malformed
# response fails loudly instead of silently changing column types.
BRONZE_SCHEMA = T.StructType([T.StructField("data", T.StructType([T.StructField("hourly", T.StructType(
    [T.StructField("time", T.ArrayType(T.StringType()))]
    + [T.StructField(src, T.ArrayType(T.DoubleType())) for src in RENAME]))]))])

RANGES = {"temp_c": (-10, 60), "rh_pct": (0, 100), "dewpoint_c": (-40, 40),
          "radiation_wm2": (0, 1500), "wind_ms": (0, 60)}


def explode_hourly(df, keys):
    h = df.select(*keys, F.posexplode("data.hourly.time").alias("i", "time"), F.col("data.hourly").alias("h"))
    cols = [F.element_at(F.col(f"h.{src}"), F.col("i") + 1).cast("double").alias(dst) for src, dst in RENAME.items()]
    out = h.select(*keys, F.to_timestamp("time", "yyyy-MM-dd'T'HH:mm").alias("ts_utc"), *cols)
    return out.withColumn("ts_local", F.from_utc_timestamp("ts_utc", "Asia/Qatar"))


def add_qc(df):
    reasons = []
    for c, (lo, hi) in RANGES.items():
        reasons.append(F.when(F.col(c).isNull(), F.lit(f"{c} missing"))
                       .when(~F.col(c).between(lo, hi), F.lit(f"{c} out of range")))
    reason = F.concat_ws("; ", *reasons)
    return df.withColumn("qc_reason", F.when(reason == "", None).otherwise(reason)) \
             .withColumn("qc_ok", F.col("qc_reason").isNull())


def ids_filter(df, point_ids):
    if point_ids.strip().upper() == "ALL":
        return df
    ids = [p.strip().upper() for p in point_ids.split(",") if p.strip()]
    return df.filter(F.upper("point_id").isin(ids))


def run_archive(spark, a):
    raw = spark.read.schema(BRONZE_SCHEMA).option("multiLine", True).json(lake_path("bronze", "archive"))
    raw = ids_filter(raw, a.point_ids).filter(F.col("year").between(a.start_year, a.end_year))
    rows = explode_hourly(raw, ["point_id", "year"]).cache()
    n_in = rows.count()
    dedup = rows.dropDuplicates(["point_id", "ts_utc"])
    silver = add_qc(dedup).withColumn("source", F.lit("archive"))
    n_out = silver.count()
    n_bad = silver.filter(~F.col("qc_ok")).count()
    # completeness: hours present vs hours in the requested span of each point-year
    span = silver.groupBy("point_id", "year").agg(
        F.count("*").alias("hours"),
        ((F.unix_timestamp(F.max("ts_utc")) - F.unix_timestamp(F.min("ts_utc"))) / 3600 + 1).alias("expected"))
    gaps = span.filter(F.col("hours") < F.col("expected")).count()
    silver.repartition("point_id", "year").write.mode("overwrite").partitionBy("point_id", "year").parquet(lake_path("silver", "archive_hourly"))
    return {"rows_in": n_in, "duplicates_removed": n_in - n_out, "rows_out": n_out,
            "qc_flagged": n_bad, "point_years_with_gaps": gaps}


def run_forecast(spark, a):
    raw = spark.read.schema(BRONZE_SCHEMA).option("multiLine", True).json(lake_path("bronze", "forecast"))
    raw = raw.withColumn("issue_date", F.col("issue_date").cast("string"))
    raw = ids_filter(raw.filter(F.col("issue_date") == a.issue_date), a.point_ids)
    rows = explode_hourly(raw, ["issue_date", "point_id"]).cache()
    n_in = rows.count()
    silver = add_qc(rows.dropDuplicates(["point_id", "ts_utc"])).withColumn("source", F.lit("forecast"))
    n_out, n_bad = silver.count(), silver.filter(~F.col("qc_ok")).count()
    silver.repartition("issue_date", "point_id").write.mode("overwrite").partitionBy("issue_date", "point_id").parquet(lake_path("silver", "forecast_hourly"))
    return {"rows_in": n_in, "duplicates_removed": n_in - n_out, "rows_out": n_out, "qc_flagged": n_bad}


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
    spark = get_spark(f"bronze_to_silver_{a.source}", driver_memory="6g")
    spark.sparkContext.setLogLevel("WARN")
    try:
        stats = run_archive(spark, a) if a.source == "archive" else run_forecast(spark, a)
    finally:
        spark.stop()
    write_audit(a.run_id, a.dag_id, f"spark_bronze_to_silver_{a.source}", a.logical_date,
                stats["rows_in"], stats["rows_out"], stats["qc_flagged"], detail=stats)
    print(json.dumps(stats))


if __name__ == "__main__":
    main()
