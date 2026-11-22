# Convenience targets (Git Bash / WSL). On plain PowerShell, run the docker compose commands directly.
up:        ## build images and start the stack
	docker compose up -d --build
down:      ## stop the stack (data volumes kept)
	docker compose down
reset:     ## stop and DELETE all data volumes (fresh start)
	docker compose down -v
ps:        ## container status
	docker compose ps
logs:      ## follow Airflow scheduler logs
	docker compose logs -f airflow-scheduler
smoke:     ## run the Phase 1 smoke-test DAG
	docker compose exec airflow-scheduler airflow dags unpause phase1_smoke_test
	docker compose exec airflow-scheduler airflow dags trigger phase1_smoke_test
test:      ## WBGT unit tests
	docker compose exec airflow-scheduler pytest -q /opt/project/wbgt/tests
