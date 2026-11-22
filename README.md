# Qatar Heat-Stress & Dust Risk Platform

End-to-end batch data pipeline that measures when and where outdoor heat in Qatar exceeds the legal
stop-work limit (WBGT 32.1 °C, Ministerial Decision No. 17 of 2021), including hazardous hours outside
the fixed midday ban (10:00–15:30, 1 June–15 September).

DSAI5102 Data Architecture & Engineering — UDST, Fall 2026.

**Stack:** Open-Meteo APIs → Airflow → MinIO (bronze/silver/gold) → PySpark → PostgreSQL → Power BI. Everything except Power BI runs in Docker Compose.

> Work in progress — built phase by phase.

## Quick start

Prerequisites: Docker Desktop (WSL2 backend, ≥ 8 GB memory allocated), Git, Power BI Desktop (Windows).

```bash
cp .env.example .env          # then edit every password in .env
docker compose up -d --build  # first build takes a few minutes
docker compose ps             # wait until all services are healthy
```

| Service | URL | Login |
| --- | --- | --- |
| Airflow | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from `.env` |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| PostgreSQL | localhost:5432, database `heatdw` | `BI_USER` (read-only) for Power BI |

Check the stack: in Airflow, unpause and trigger **`phase1_smoke_test`** — all tasks green means
MinIO, Spark, Postgres and both external APIs work.

Stop with `docker compose down` (data kept) or `docker compose down -v` (wipe all data).

## Project structure

| Folder | Purpose |
| --- | --- |
| `docker/` | Custom Airflow image (Java, PySpark, S3A + JDBC jars) |
| `airflow/dags/` | `backfill_dag.py`, `daily_dag.py` |
| `ingestion/` | Open-Meteo extract → MinIO bronze |
| `spark/` | Bronze → silver → gold (WBGT, risk flags) → Postgres |
| `wbgt/` | WBGT / wet-bulb formulas and unit tests |
| `seeds/` | Reference tables: sites, heat-stress rules, risk levels |
| `reference/` | Cited source files: site selection, official Qatar boundaries |
| `sql/` | Database init (schemas, roles, audit) and warehouse SQL |
| `scripts/` | Helpers (e.g. `make_ref_sites.py`) |
| `benchmark/` | DuckDB vs PostgreSQL query benchmark |
| `powerbi/` | Power BI project (.pbip), .pbix, PDF export |
| `docs/` | Architecture diagram, screenshots |

## Data sources and attribution

Weather and air-quality data by [Open-Meteo](https://open-meteo.com/) (CC BY 4.0), based on ERA5 reanalysis
and the Copernicus Atmosphere Monitoring Service (CAMS ENSEMBLE).
