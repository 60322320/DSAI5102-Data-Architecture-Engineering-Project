#!/bin/bash
# Runs once when the Postgres volume is first created (docker-entrypoint-initdb.d).
# Creates: Airflow metadata DB, the heatdw warehouse, least-privilege roles, schemas, audit table.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-SQL
  CREATE DATABASE airflow;
  CREATE DATABASE heatdw;
  CREATE ROLE ${ETL_USER} LOGIN PASSWORD '${ETL_PASSWORD}';
  CREATE ROLE ${BI_USER}  LOGIN PASSWORD '${BI_PASSWORD}';
  GRANT CONNECT ON DATABASE heatdw TO ${ETL_USER}, ${BI_USER};
SQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname heatdw <<-SQL
  -- Layers of the warehouse (ELT: staging -> core star schema -> marts)
  CREATE SCHEMA staging AUTHORIZATION ${ETL_USER};
  CREATE SCHEMA core    AUTHORIZATION ${ETL_USER};
  CREATE SCHEMA marts   AUTHORIZATION ${ETL_USER};
  CREATE SCHEMA audit   AUTHORIZATION ${ETL_USER};

  -- Power BI reads marts and core only (read-only role)
  GRANT USAGE ON SCHEMA marts, core, audit TO ${BI_USER};
  ALTER DEFAULT PRIVILEGES FOR ROLE ${ETL_USER} IN SCHEMA marts GRANT SELECT ON TABLES TO ${BI_USER};
  ALTER DEFAULT PRIVILEGES FOR ROLE ${ETL_USER} IN SCHEMA core  GRANT SELECT ON TABLES TO ${BI_USER};
  ALTER DEFAULT PRIVILEGES FOR ROLE ${ETL_USER} IN SCHEMA audit GRANT SELECT ON TABLES TO ${BI_USER};

  -- One row per pipeline step per run: the evidence behind the "pipeline health" page
  SET ROLE ${ETL_USER};
  CREATE TABLE audit.pipeline_runs (
    run_id         text        NOT NULL,
    dag_id         text        NOT NULL,
    task_id        text        NOT NULL,
    logical_date   date,
    rows_in        bigint,
    rows_out       bigint,
    rows_rejected  bigint,
    status         text        NOT NULL,
    detail         text,
    finished_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, task_id)
  );
  RESET ROLE;
SQL

echo "heatdw initialised: schemas staging/core/marts/audit, roles ${ETL_USER} and ${BI_USER}"
