"""Gold DAG: Silver Iceberg tables -> DuckDB Gold star schema & marts via dbt."""

from __future__ import annotations

import os
import subprocess
from datetime import timedelta
from urllib.parse import urlparse

import pendulum
from airflow.datasets import Dataset
from airflow.decorators import dag, task

SILVER_DATASET = Dataset("iceberg://lake/silver/occurrence")
IUCN_DATASET = Dataset("iceberg://lake/silver/iucn_redlist")
CLIMATE_DATASET = Dataset("iceberg://lake/silver/climate_monthly")
DBT_DIR = "/opt/airflow/dbt"


def _dbt_env() -> dict[str, str]:
    from biodiversity_lakehouse.config import get_settings

    s = get_settings()
    parsed = urlparse(s.s3_endpoint)
    endpoint_host = parsed.netloc or s.s3_endpoint
    env = os.environ.copy()
    env.setdefault("S3_ENDPOINT_HOST", endpoint_host)
    env.setdefault("MINIO_ROOT_USER", s.minio_root_user)
    env.setdefault("MINIO_ROOT_PASSWORD", s.minio_root_password)
    env.setdefault("WAREHOUSE_BUCKET", s.warehouse_bucket)
    return env


def _run_dbt(*args: str) -> None:
    cmd = ["dbt", *args, "--profiles-dir", DBT_DIR, "--project-dir", DBT_DIR]
    result = subprocess.run(cmd, env=_dbt_env(), capture_output=True, text=True)
    if result.stdout:
        print(result.stdout)
    if result.stderr:
        print(result.stderr)
    result.check_returncode()


@dag(
    dag_id="gold_dbt",
    description="Build Gold star schema and biodiversity marts from Silver Iceberg tables via dbt",
    schedule=(SILVER_DATASET & IUCN_DATASET) | CLIMATE_DATASET,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["gold", "dbt"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
)
def gold_dbt():
    @task
    def dbt_run() -> None:
        _run_dbt("run")

    @task
    def dbt_test() -> None:
        _run_dbt("test")

    @task
    def dbt_docs() -> None:
        _run_dbt("docs", "generate")

    dbt_run() >> dbt_test() >> dbt_docs()


gold_dbt()
