# Shortcuts for Git Bash / WSL. On plain PowerShell, copy the command under each target.
AIRFLOW = docker compose exec airflow-scheduler airflow

up:         ## build images and start the stack
	docker compose up -d --build
down:       ## stop the stack (data kept)
	docker compose down
reset:      ## stop and DELETE all data (fresh start)
	docker compose down -v
ps:         ## container status
	docker compose ps
logs:       ## follow the Airflow scheduler log
	docker compose logs -f airflow-scheduler
check:      ## run the stack_check DAG (MinIO, Spark, Postgres, APIs)
	$(AIRFLOW) dags unpause stack_check
	$(AIRFLOW) dags trigger stack_check
test:       ## WBGT formula unit tests
	docker compose exec airflow-scheduler pytest -q /opt/project/wbgt/tests
quick-run:  ## small free run: 2 sites x 2 years (no API key needed, ~15 min)
	$(AIRFLOW) dags unpause heat_backfill
	$(AIRFLOW) dags trigger heat_backfill --conf '{"start_year": 2024, "end_year": 2025, "point_ids": "S06,S12"}'
full-run:   ## full history: 28 points x 1980-today (API key recommended)
	$(AIRFLOW) dags unpause heat_backfill
	$(AIRFLOW) dags trigger heat_backfill
daily-on:   ## switch on the daily 04:00 forecast DAG
	$(AIRFLOW) dags unpause heat_daily
benchmark:  ## warehouse performance evidence -> benchmark/results.md
	docker compose exec airflow-scheduler python /opt/project/benchmark/run_benchmark.py

.PHONY: up down reset ps logs check test quick-run full-run daily-on benchmark
