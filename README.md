# Qatar Heat-Stress & Dust Risk Platform

End-to-end batch data pipeline that measures when and where outdoor heat in Qatar exceeds the legal
stop-work limit (WBGT 32.1 °C, Ministerial Decision No. 17 of 2021), including hazardous hours outside
the fixed midday ban (10:00–15:30, 1 June–15 September).

DSAI5102 Data Architecture & Engineering — UDST, Fall 2026.

**Stack:** Open-Meteo APIs → Airflow → MinIO (bronze/silver/gold) → PySpark → PostgreSQL + dbt → Power BI, all in Docker Compose.

> Work in progress. Setup instructions will be completed as each phase is built.

## Project structure

| Folder | Purpose |
| --- | --- |
| `docker/` | Custom Airflow image (Java, PySpark, dbt) |
| `airflow/dags/` | `backfill_dag.py`, `daily_dag.py` |
| `ingestion/` | Open-Meteo extract → MinIO bronze |
| `spark/` | Bronze → silver → gold (WBGT, risk flags) → Postgres |
| `wbgt/` | WBGT / wet-bulb formulas and unit tests |
| `dbt/heat/` | Seeds, staging, core star schema, marts |
| `sql/` | Database init: schemas, roles, audit table |
| `scripts/` | Helpers (e.g. `make_ref_sites.py`) |
| `benchmark/` | DuckDB vs PostgreSQL query benchmark |
| `powerbi/` | Power BI project (.pbip), .pbix, PDF export |
| `docs/` | Architecture diagram, dbt lineage, screenshots |

## Data sources and attribution

Weather and air-quality data by [Open-Meteo](https://open-meteo.com/) (CC BY 4.0), based on ERA5 reanalysis
and the Copernicus Atmosphere Monitoring Service (CAMS ENSEMBLE).
