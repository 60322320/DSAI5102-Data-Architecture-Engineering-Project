# Qatar Heat-Stress Risk Pipeline

**Goal:** measure *when* and *where* outdoor heat in Qatar crosses the legal stop-work limit, and how much of that danger the fixed summer midday ban leaves uncovered.

Qatar law (Ministerial Decision No. 17 of 2021) requires outdoor work to stop whenever the heat-stress index **WBGT exceeds 32.1 °C**. In practice employers follow a fixed rule: **no outdoor work 10:00–15:30, 1 June – 15 September**. This project builds an end-to-end data pipeline that computes hourly WBGT at 28 cited locations from 1980 to today, plus a 7-day forecast, and shows the gap between the fixed ban and the real hazard.

DSAI5102 Data Architecture & Engineering, UDST, Fall 2026. Individual project.

![Architecture](docs/architecture.png)

## The five questions

| # | Question | Where it is answered |
|---|---|---|
| Q1 | **Coverage gap:** how many stop-work hours fall outside the ban? | Page 1 *The ban gap* · `marts.coverage_gap_yearly`, `marts.hour_month_profile` |
| Q2 | **Location:** which sites and municipalities are most exposed, coastal or inland? | Page 2 *Where* · `marts.coverage_gap_yearly`, `core.dim_location` |
| Q3 | **Trend:** are dangerous hours increasing, and has the WBGT distribution shifted since the 1980s? | Page 3 *Trend* · `marts.coverage_gap_yearly`, `marts.decade_shift`, `marts.decade_psi` |
| Q4 | **Rule impact:** how much more does the 2021 rule cover than the 2007 rule? | Page 1 *The ban gap* · `marts.coverage_gap_yearly` |
| Q5 | **Outlook:** which hours in the next 7 days exceed the limit? | Page 4 *Next 7 days* · `marts.forecast_next7` |

**Headline results (1980–2026, 28 points):** 46,875 stop-work hours; **35.8 % fall outside the 2021 ban**, mostly 16:00–19:00 in July–August and in the second half of September. The 2021 rule covers 64.2 % of the hazard, against 37.2 % under the 2007 rule. August alone holds ~70 % of all stop-work hours. Coastal points face about twice the exposure of inland points (48.6 vs 25.9 hours per point-year); the most exposed sites are Lusail (72.6), Mesaieed (67.6) and Hamad Port (66.5), and inland Al Shahaniya the least (17.4). Stop-work hours per point-year in 2016–2025 are about 5.3× the 1980s level, and the hourly WBGT distribution has shifted every decade (PSI vs 1980s: 0.027 → 0.208).

## Architecture

| Layer | Tool | What it does here | Why this tool |
|---|---|---|---|
| Orchestration | **Apache Airflow** 2.10 | Two DAGs: `heat_backfill` (history, run once) and `heat_daily` (forecast, every day 04:00 Doha) | Batch sources that update hourly/daily; retries, scheduling, dynamic task mapping |
| Data lake | **MinIO** (S3) + Parquet | `bronze/` raw JSON → `silver/` clean Parquet → `gold/` WBGT and risk flags | Keeps immutable raw history; reprocess without calling the API again |
| Processing | **PySpark** (local mode) | Parse, quality-flag, compute wet bulb, WBGT, risk level and ban flags, daily aggregates | Scalable column transformations; same code would run on a cluster |
| Warehouse | **PostgreSQL 16** | Staging → star schema (partitioned fact) → materialized views (marts) | Keys, upserts, roles and a server Power BI connects to; see [performance evidence](benchmark/results.md) |
| Dashboard | **Power BI Desktop** | 5-page report on the marts, one page per question | Star schema maps directly to its model |
| Reproducibility | **Docker Compose** | Everything except Power BI runs with one command | Same setup on any machine |

**Design principles:** ELT (schema-on-read in the lake, schema-on-write in the warehouse) · idempotent (re-running a period replaces it, never duplicates it) · secrets only in `.env` · least-privilege database roles (`etl_writer` writes, `bi_reader` only reads).

## Quick start

**Prerequisites:** Docker Desktop (≥ 8 GB memory for Docker), Git, Power BI Desktop (Windows). About 10 GB free disk for the full history.

```bash
git clone <this repo> && cd <repo folder>
cp .env.example .env            # then change every password (letters and numbers only)
docker compose up -d --build    # first build takes ~5 minutes
docker compose ps               # wait until all services are running / healthy
```

| Service | URL | Login |
|---|---|---|
| Airflow | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| PostgreSQL | localhost:5432, database `heatdw` | `BI_USER` / `BI_PASSWORD` (read-only) |

**Check the stack:** in Airflow, unpause and trigger **`stack_check`** (or `make check`). All tasks green means MinIO, Spark, Postgres and both external APIs work.

## Run the pipeline

### Option A: quick run (free, ~15 minutes)
No API key needed. Loads 2 sites (Lusail `S06`, Al Shahaniya `S12`) for 2024–2025 through every layer.

In Airflow: **heat_backfill → Trigger DAG w/ config**, and set:
```json
{"start_year": 2024, "end_year": 2025, "point_ids": "S06,S12"}
```
or run `make quick-run`.

### Option B: full history (28 points × 1980 → today)
Trigger **heat_backfill** with its defaults (`make full-run`). This downloads ~11.5 million hourly rows. With an Open-Meteo Professional key in `.env` (`OPEN_METEO_API_KEY`) it runs 8 downloads in parallel; without one it uses the free servers with throttling and may hit their daily limit. If a run stops, trigger it again: years already in the lake are skipped.

### Daily forecast
Unpause **heat_daily** (`make daily-on`). It runs every day at 04:00 Doha time: downloads the 7-day forecast for all 28 points and pushes it through the same lake → Spark → warehouse → checks → marts chain.

### Parameters of `heat_backfill`
| Parameter | Default | Meaning |
|---|---|---|
| `start_year`, `end_year` | 1980, current year | Years to load |
| `point_ids` | `ALL` | `ALL` or comma-separated ids, e.g. `S06,S12,G03` (see `reference/site_selection.csv`) |
| `force` | false | Re-download years already in the lake |

## Power BI report

1. Open `powerbi/qatar_heat_risk.pbix`.
2. If asked for credentials: **Database** tab, user `BI_USER`, password `BI_PASSWORD` from `.env`.
3. If you see an SSL/encryption error: **File → Options and settings → Data source settings → Edit Permissions →** untick **Encrypt connections** (the local database has no SSL).
4. **Home → Refresh.**

| Page | Answers | Shows |
|---|---|---|
| 1. The ban gap | Q1, Q4 | Total stop-work hours, % outside the 2021 ban, coverage of the 2007 vs 2021 rule; hours outside each ban window by year; month × hour heatmap with the 2021 ban window marked |
| 2. Where | Q2 | Municipality map, stop-work hours per point-year by named site (coastal/inland), coastal vs inland |
| 3. Trend | Q3 | Stop-work hours per point-year by year with trend line, WBGT distribution 1980s vs 2020s, PSI by decade |
| 4. Next 7 days | Q5 | Forecast issue date and peak WBGT, hourly forecast vs the 32.1 °C limit, daily maximum by site, table of hours above the limit |
| 5. Pipeline health | Engineering | Last run, automatic daily runs, rows loaded, rows per backfill step, audit log |

A PDF export of the report is in `powerbi/`.

## Data model

```
staging.*  (raw Spark output, truncated and reloaded each run)
   │
core.dim_location   28 points: name, type, sector, municipality, coast distance, coordinate source
core.dim_datetime   every hour 1979–2031 (local time, month, season, decade)
core.dim_rule       2007 and 2021 heat-stress rules
core.dim_risk_level Low < 28 · Caution 28–30 · High 30–32.1 · Stop work > 32.1 °C
core.fact_hourly_risk   point × hour, ~11.5M rows, partitioned by year, indexed
core.fact_daily_risk    point × day aggregates
core.fact_forecast_risk point × forecast hour × issue date
   │
marts.*  materialized views, one per dashboard need, exposed to Power BI as plain views
```

**Data quality:** after every load, SQL checks in the DAG verify completeness (staging rows = fact rows), WBGT in a physical range, WBGT ≤ air temperature, stop-work flag consistency, ≥ 99 % valid rows, no over-full years and all locations resolved. A failed check fails the run before the marts are rebuilt. Every step writes a row to `audit.pipeline_runs` (shown on page 5).

**Performance evidence:** `make benchmark` measures partition pruning, materialized views vs live queries, and row vs column storage. Results: [benchmark/results.md](benchmark/results.md).

## How WBGT is calculated

1. Wet-bulb temperature from air temperature and relative humidity (Stull 2011), capped at air temperature.
2. **WBGT = 0.7 × wet bulb + 0.3 × air temperature** (indoor/shade formula, Lemke & Kjellstrom 2012).

The shade formula ignores direct sun, so results are a **conservative lower bound** for workers in the sun. A simplified daytime formula is kept as a comparison column (`wbgt_day_c`); it was rejected as the main measure because it gives implausible values in Gulf humidity (up to 44.8 °C). Unit tests: `make test`.

## Repository structure

| Path | Contents |
|---|---|
| `airflow/dags/` | `heat_backfill.py`, `heat_daily.py`, `stack_check.py`, `dq_checks.py` (quality checks) |
| `ingestion/` | Open-Meteo client, location builder (cited sources + official boundaries), lake helpers, audit |
| `spark/` | `bronze_to_silver.py`, `silver_to_gold.py`, `load_warehouse.py` |
| `wbgt/` | WBGT and wet-bulb formulas + unit tests |
| `sql/init/` | Databases, schemas, roles, audit table (runs on first start) |
| `sql/warehouse/` | Core tables, dimensions, facts, marts |
| `seeds/` | Heat-stress rules (2007, 2021) and risk levels |
| `reference/` | Cited site list and official Qatar municipality boundaries |
| `powerbi/` | Report (`qatar_heat_risk.pbix`), its PDF export, the municipality map file and the script that builds it |
| `benchmark/` | Warehouse performance script and results |
| `docs/` | Architecture diagram, screenshots |
| `docker/airflow/` | Airflow image with Java, PySpark and the S3/JDBC jars |

## Troubleshooting

| Problem | Fix |
|---|---|
| Port 5432 already in use | Set `POSTGRES_PORT=5433` in `.env`, restart, connect Power BI to `localhost:5433` |
| Spark task killed / out of memory | Give Docker Desktop more memory (Settings → Resources, ≥ 8 GB) |
| Open-Meteo `429 Too Many Requests` | Free-tier limit: wait and re-trigger (completed years are skipped), or add an API key |
| Power BI cannot connect (SSL) | Untick *Encrypt connections* (see Power BI section) |
| Shell scripts fail with `\r` errors on Windows | Keep `.gitattributes` (forces LF line endings), re-clone |
| MinIO image | Uses the Chainguard MinIO build because the official images were removed from Docker Hub in 2026 |

## Limitations

- **WBGT is estimated** from reanalysis weather, not measured on site, and the shade formula underestimates exposure in direct sun.
- **Spatial resolution:** the reanalysis grid is roughly 10–30 km, so a "site" is the value of its grid cell, not a point measurement.
- **No validation against measured WBGT.** A Liljegren-model comparison is planned future work.
- Municipality boundaries are the 2015 official set. Data-quality results are visible in Airflow, not yet written to the audit table.

## Data sources and licences

- Weather: [Open-Meteo](https://open-meteo.com/) Historical Weather and Forecast APIs (CC BY 4.0), based on ECMWF ERA5.
- Boundaries: [geoBoundaries](https://www.geoboundaries.org/) Qatar ADM1, source Qatar Open Data Portal (CC BY 4.0).
- Coordinates: Wikipedia, [Countries-States-Cities database](https://github.com/dr5hn/countries-states-cities-database) (ODbL), UN/LOCODE (Hamad Port). Each site's source is listed in `reference/site_selection.csv`.
- Law: Qatar Ministerial Decision No. 17 of 2021 (via ILO); 2007 midday-break rule.
- Stull, R. (2011). *Wet-bulb temperature from relative humidity and air temperature.* J. Appl. Meteor. Climatol. 50(11).
- Lemke, B., & Kjellstrom, T. (2012). *Calculating workplace WBGT from meteorological data: A tool for climate change assessment.* Industrial Health 50(4).
- Brimicombe, C., et al. (2023). *Wet bulb globe temperature: Indicating extreme heat risk on a global grid.* GeoHealth 7(2).
