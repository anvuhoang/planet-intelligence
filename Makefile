.PHONY: help init up down logs shell test lint dbt-run dbt-test dbt-docs dashboard

help:
	@echo "make init      - create .env from .env.example if missing"
	@echo "make up        - build and start MinIO, Postgres, Airflow, and JupyterLab"
	@echo "make down      - stop all services"
	@echo "make logs      - tail airflow-scheduler logs"
	@echo "make shell     - open a bash shell inside airflow-scheduler"
	@echo "make test      - run pytest suite inside container"
	@echo "make lint      - run ruff linter inside container"
	@echo "make dbt-run   - run dbt Gold models inside container"
	@echo "make dbt-test  - run dbt Gold data tests inside container"
	@echo "make dbt-docs  - generate dbt documentation catalog inside container"
	@echo "make dashboard - launch local Streamlit dashboard"

init:
	@test -f .env || cp .env.example .env
	@echo ".env is ready"

up: init
	docker compose up -d --build

down:
	docker compose down

logs:
	docker compose logs -f airflow-scheduler

shell:
	docker compose exec airflow-scheduler bash

test:
	docker compose exec airflow-scheduler pytest -q

lint:
	docker compose exec airflow-scheduler ruff check src tests dags dashboard

dbt-run:
	docker compose exec airflow-scheduler dbt run --profiles-dir /opt/airflow/dbt --project-dir /opt/airflow/dbt

dbt-test:
	docker compose exec airflow-scheduler dbt test --profiles-dir /opt/airflow/dbt --project-dir /opt/airflow/dbt

dbt-docs:
	docker compose exec airflow-scheduler dbt docs generate --profiles-dir /opt/airflow/dbt --project-dir /opt/airflow/dbt

dashboard:
	streamlit run dashboard/app.py
