"""heat_daily: refresh the 7-day forecast every morning (04:00 Doha time).

Steps: prepare lake -> read locations -> extract forecast per point -> audit ->
Spark bronze->silver -> Spark silver->gold. Archive top-up, load and SQL follow (Phases 4-5).
"""
import pendulum
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.operators.python import get_current_context


def _issue_date(context) -> str:
    return context["data_interval_end"].in_timezone("Asia/Qatar").to_date_string()


@dag(
    dag_id="heat_daily",
    schedule="0 4 * * *",
    start_date=pendulum.datetime(2026, 11, 20, tz="Asia/Qatar"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=5)},
    tags=["heat", "daily"],
    doc_md=__doc__,
)
def heat_daily():

    @task
    def prepare_lake():
        from ingestion.lake import ensure_bucket
        return ensure_bucket()

    @task
    def load_points(_bucket):
        from botocore.exceptions import ClientError
        from ingestion.locations import build_locations, read_locations_from_lake, write_locations_to_lake
        try:
            return read_locations_from_lake()
        except ClientError:          # first ever run: build the location table
            rows, extras = build_locations()
            write_locations_to_lake(rows, extras)
            return read_locations_from_lake()

    @task(max_active_tis_per_dag=8)
    def extract_forecast(point: dict):
        from ingestion.extract import extract_forecast as run
        return run(point, _issue_date(get_current_context()))

    @task
    def audit_forecast(results):
        from ingestion.audit import write_audit
        results = list(results)
        ctx = get_current_context()
        write_audit(ctx, "extract_forecast", rows_out=sum(r["hours"] for r in results),
                    detail={"points": len(results), "issue_date": _issue_date(ctx)})

    spark_args = ("--source forecast --issue-date {{ data_interval_end.in_timezone('Asia/Qatar').to_date_string() }} "
                  "--run-id '{{ run_id }}' --dag-id '{{ dag.dag_id }}' --logical-date {{ ds }}")
    spark_silver = BashOperator(task_id="spark_bronze_to_silver",
                                bash_command="cd /opt/project && python -m spark.bronze_to_silver " + spark_args)
    spark_gold = BashOperator(task_id="spark_silver_to_gold",
                              bash_command="cd /opt/project && python -m spark.silver_to_gold " + spark_args)

    audit_forecast(extract_forecast.expand(point=load_points(prepare_lake()))) >> spark_silver >> spark_gold


heat_daily()
