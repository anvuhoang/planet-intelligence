"""IUCN Red List DAG: Download IUCN DwC-A -> lake.bronze.iucn_redlist & lake.silver.iucn_redlist."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.datasets import Dataset
from airflow.decorators import dag, task

IUCN_DATASET = Dataset("iceberg://lake/silver/iucn_redlist")


@dag(
    dag_id="iucn_redlist",
    description="Ingest IUCN Red List global assessments and synonyms into Bronze and Silver",
    schedule="@monthly",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["bronze", "silver", "iucn"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
)
def iucn_redlist():
    @task
    def fetch_archive() -> str:
        from biodiversity_lakehouse.config import get_settings
        from biodiversity_lakehouse.ingestion import iucn

        return str(iucn.fetch_iucn_archive(get_settings()))

    @task(outlets=[IUCN_DATASET])
    def load_tables(data_dir: str) -> dict[str, int]:
        from biodiversity_lakehouse.ingestion import iucn
        from biodiversity_lakehouse.spark import build_spark

        spark = build_spark("iucn_redlist")
        try:
            return iucn.build_iucn_tables(spark, Path(data_dir))
        finally:
            spark.stop()

    load_tables(fetch_archive())


iucn_redlist()
