"""Phase 1 smoke test: proves every component of the stack works together.

Run it once from the Airflow UI after `docker compose up`. All five tasks green =
Phase 1 done. It also checks the two external APIs the pipeline depends on.
"""
import io
import os

import pendulum
import requests
from airflow.decorators import dag, task

BUCKET = os.environ.get("LAKE_BUCKET", "heat-lake")


@dag(
    dag_id="phase1_smoke_test",
    schedule=None,
    start_date=pendulum.datetime(2026, 11, 1, tz="Asia/Qatar"),
    catchup=False,
    tags=["setup"],
    doc_md=__doc__,
)
def smoke_test():

    @task
    def check_minio():
        from ingestion.lake import ensure_bucket, s3_client
        ensure_bucket()                      # creates heat-lake on first run (idempotent)
        s3 = s3_client()
        s3.put_object(Bucket=BUCKET, Key="_smoke/hello.txt", Body=b"hello lake")
        body = s3.get_object(Bucket=BUCKET, Key="_smoke/hello.txt")["Body"].read()
        assert body == b"hello lake", body
        return "MinIO read/write OK"

    @task
    def check_spark():
        from spark.common import get_spark, lake_path
        spark = get_spark("smoke_test", driver_memory="1g")
        try:
            df = spark.createDataFrame([(1, "Doha", 41.5), (2, "Dukhan", 43.0)], ["id", "site", "temp_c"])
            path = lake_path("_smoke", "spark_parquet")
            df.write.mode("overwrite").parquet(path)
            n = spark.read.parquet(path).count()
            assert n == 2, n
            return f"Spark {spark.version} wrote/read Parquet on MinIO OK"
        finally:
            spark.stop()

    @task
    def check_postgres():
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        hook = PostgresHook(postgres_conn_id="heatdw")
        user = hook.get_first("select current_user")[0]
        schemas = {r[0] for r in hook.get_records(
            "select schema_name from information_schema.schemata where schema_name in ('staging','core','marts','audit')")}
        assert schemas == {"staging", "core", "marts", "audit"}, schemas
        return f"Postgres OK as {user}; schemas {sorted(schemas)}"

    @task
    def check_open_meteo():
        r = requests.get("https://archive-api.open-meteo.com/v1/archive", timeout=60, params={
            "latitude": 25.2855, "longitude": 51.531, "start_date": "2024-07-01", "end_date": "2024-07-01",
            "hourly": "temperature_2m,relative_humidity_2m,shortwave_radiation,wind_speed_10m", "timezone": "GMT"})
        r.raise_for_status()
        temps = r.json()["hourly"]["temperature_2m"]
        assert len(temps) == 24, len(temps)
        return f"Open-Meteo OK: Doha 1 Jul 2024 max {max(temps)} C"

    @task
    def check_wikipedia_coordinates():
        r = requests.get("https://en.wikipedia.org/w/api.php", timeout=60,
                         headers={"User-Agent": "DSAI5102-student-project/1.0 (UDST)"},
                         params={"action": "query", "prop": "coordinates", "format": "json",
                                 "titles": "Ras Laffan Industrial City"})
        r.raise_for_status()
        page = next(iter(r.json()["query"]["pages"].values()))
        coords = page.get("coordinates")
        assert coords, page
        return f"Wikipedia coordinates OK: Ras Laffan {coords[0]['lat']}, {coords[0]['lon']}"

    check_minio() >> check_spark()
    check_postgres()
    check_open_meteo()
    check_wikipedia_coordinates()


smoke_test()
