"""Write one audit row per pipeline step (feeds the Power BI 'pipeline health' page)."""
import json


def write_audit(context, task_label: str, rows_in=None, rows_out=None, rows_rejected=0,
                status="success", detail=None) -> None:
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    hook = PostgresHook(postgres_conn_id="heatdw")
    hook.run(
        """
        INSERT INTO audit.pipeline_runs
          (run_id, dag_id, task_id, logical_date, rows_in, rows_out, rows_rejected, status, detail)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (run_id, task_id) DO UPDATE SET
          rows_in = EXCLUDED.rows_in, rows_out = EXCLUDED.rows_out,
          rows_rejected = EXCLUDED.rows_rejected, status = EXCLUDED.status,
          detail = EXCLUDED.detail, finished_at = now()
        """,
        parameters=(context["run_id"], context["dag"].dag_id, task_label, context["ds"],
                    rows_in, rows_out, rows_rejected, status,
                    json.dumps(detail) if detail is not None else None),
    )
