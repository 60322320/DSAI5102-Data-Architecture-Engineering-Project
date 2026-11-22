"""Write an audit row straight from a Spark job (psycopg2, ETL role from env)."""
import json
import os

import psycopg2


def write_audit(run_id, dag_id, task_id, logical_date, rows_in, rows_out, rows_rejected, status="success", detail=None):
    conn = psycopg2.connect(host="postgres", dbname="heatdw", user=os.environ["ETL_USER"],
                            password=os.environ["ETL_PASSWORD"])
    with conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO audit.pipeline_runs
                 (run_id, dag_id, task_id, logical_date, rows_in, rows_out, rows_rejected, status, detail)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
               ON CONFLICT (run_id, task_id) DO UPDATE SET rows_in=EXCLUDED.rows_in, rows_out=EXCLUDED.rows_out,
                 rows_rejected=EXCLUDED.rows_rejected, status=EXCLUDED.status, detail=EXCLUDED.detail, finished_at=now()""",
            (run_id, dag_id, task_id, logical_date, rows_in, rows_out, rows_rejected, status,
             json.dumps(detail) if detail is not None else None))
    conn.close()
