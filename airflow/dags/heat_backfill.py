"""heat_backfill: load hourly weather history into the lake (run manually).

Steps: prepare lake -> build cited locations -> select points -> extract the archive per
point (one mapped task per point, looping over years) -> audit -> Spark bronze->silver ->
Spark silver->gold (WBGT, risk, ban flags). Warehouse load and SQL steps follow (Phase 4).

Parameters let the same DAG run a thin slice (e.g. point_ids=S07, 2024..2024) or the
full history (ALL, 1980..current year). Completed years already in bronze are skipped,
so an interrupted backfill can simply be re-triggered.
"""
from datetime import date

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import get_current_context

from ingestion import openmeteo

PARALLEL = 8 if openmeteo.PAID else 2


@dag(
    dag_id="heat_backfill",
    schedule=None,
    start_date=pendulum.datetime(2026, 11, 1, tz="Asia/Qatar"),
    catchup=False,
    max_active_runs=1,
    tags=["heat", "backfill"],
    doc_md=__doc__,
    params={
        "start_year": Param(1980, type="integer", minimum=1940),
        "end_year": Param(date.today().year, type="integer"),
        "point_ids": Param("ALL", type="string", description="ALL, or comma-separated ids e.g. S07,S01,G03"),
        "force": Param(False, type="boolean", description="Re-download years already in bronze"),
    },
)
def heat_backfill():

    @task
    def prepare_lake():
        from ingestion.lake import ensure_bucket
        return ensure_bucket()

    @task
    def build_locations():
        from ingestion.audit import write_audit
        from ingestion.locations import build_locations as build, write_locations_to_lake
        rows, extras = build()
        summary = write_locations_to_lake(rows, extras)
        write_audit(get_current_context(), "build_locations", rows_out=summary["points"], detail=summary)
        return summary

    @task
    def select_points(_locations_summary):
        from ingestion.locations import read_locations_from_lake
        params = get_current_context()["params"]
        points = read_locations_from_lake()
        wanted = params["point_ids"].strip().upper()
        if wanted != "ALL":
            ids = {p.strip() for p in wanted.split(",") if p.strip()}
            points = [p for p in points if p["point_id"].upper() in ids]
            missing = ids - {p["point_id"].upper() for p in points}
            if missing:
                raise ValueError(f"Unknown point ids: {sorted(missing)}")
        return points

    @task(max_active_tis_per_dag=PARALLEL, retries=2)
    def extract_archive(point: dict):
        from ingestion.extract import extract_archive_point
        p = get_current_context()["params"]
        years = list(range(int(p["start_year"]), int(p["end_year"]) + 1))
        return extract_archive_point(point, years, force=bool(p["force"]))

    @task
    def audit_extract(results):
        from ingestion.audit import write_audit
        results = list(results)
        hours = sum(r["hours"] for r in results)
        detail = {"points": len(results), "years_fetched": sum(r["fetched"] for r in results),
                  "years_skipped": sum(r["skipped"] for r in results), "paid_api": openmeteo.PAID}
        write_audit(get_current_context(), "extract_archive", rows_out=hours, detail=detail)
        return detail

    spark_args = ("--source archive --point-ids '{{ params.point_ids }}' "
                  "--start-year {{ params.start_year }} --end-year {{ params.end_year }} "
                  "--run-id '{{ run_id }}' --dag-id '{{ dag.dag_id }}' --logical-date {{ ds }}")
    spark_silver = BashOperator(task_id="spark_bronze_to_silver",
                                bash_command="cd /opt/project && python -m spark.bronze_to_silver " + spark_args)
    spark_gold = BashOperator(task_id="spark_silver_to_gold",
                              bash_command="cd /opt/project && python -m spark.silver_to_gold " + spark_args)

    locs = build_locations()
    prepare_lake() >> locs
    audit_extract(extract_archive.expand(point=select_points(locs))) >> spark_silver >> spark_gold


heat_backfill()
