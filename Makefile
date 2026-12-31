.PHONY: help init up down logs shell test lint dbt-run dbt-test dashboard

help:
	@echo "make init      - tạo .env từ .env.example"
	@echo "make up        - build và chạy MinIO + Postgres + Airflow (UI: :8080)"
	@echo "make down      - dừng dịch vụ"
	@echo "make logs      - xem log scheduler"
	@echo "make shell     - mở shell trong container scheduler"
	@echo "make test      - chạy pytest trong container"
	@echo "make lint      - ruff check"
	@echo "make dbt-run   - chạy dbt Gold models trong container"
	@echo "make dbt-test  - chạy dbt tests trong container"
	@echo "make dashboard - chạy Streamlit dashboard trên máy local"

init:
	@test -f .env || cp .env.example .env
	@echo ".env sẵn sàng"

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

dashboard:
	streamlit run dashboard/app.py
