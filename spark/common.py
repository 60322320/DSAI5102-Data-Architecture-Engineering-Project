"""Shared Spark session for all jobs.

Spark runs in local mode inside the Airflow container (no separate cluster):
the data volume (~11M hourly rows) fits comfortably on one machine, and the same
code would run unchanged on a cluster by changing `master`.
"""
import glob
import os

from pyspark.sql import SparkSession

JARS_DIR = "/opt/spark-jars"


def lake_path(*parts: str) -> str:
    """s3a:// path inside the data-lake bucket, e.g. lake_path('silver', 'hourly')."""
    bucket = os.environ.get("LAKE_BUCKET", "heat-lake")
    return "s3a://" + "/".join([bucket, *parts])


def get_spark(app_name: str, driver_memory: str = "4g") -> SparkSession:
    jars = ",".join(sorted(glob.glob(f"{JARS_DIR}/*.jar")))
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.jars", jars)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        # single machine: fewer, larger shuffle partitions than the cluster default of 200
        .config("spark.sql.shuffle.partitions", "32")
        # Overwrite only the partitions a run writes -> re-runs are idempotent
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # MinIO through the S3A connector
        .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("MINIO_ENDPOINT", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )


def jdbc_url() -> str:
    return "jdbc:postgresql://postgres:5432/heatdw"


def jdbc_props() -> dict:
    return {"user": os.environ["ETL_USER"], "password": os.environ["ETL_PASSWORD"], "driver": "org.postgresql.Driver"}
