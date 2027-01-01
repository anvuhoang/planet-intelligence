"""Earth DAG: Open-Meteo ERA5 daily weather -> Bronze -> Silver monthly H3 climate."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.datasets import Dataset
from airflow.decorators import dag, task

CLIMATE_DATASET = Dataset("iceberg://lake/silver/climate_monthly")


@dag(
    dag_id="climate_earth",
    description="Ingest ERA5 historical weather for Vietnam H3 cells into Bronze and Silver",
    schedule="@monthly",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["earth", "climate", "h3"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
)
def climate_earth():
    @task
    def fetch_climate() -> str:
        from biodiversity_lakehouse.config import get_settings
        from biodiversity_lakehouse.ingestion import climate
        from biodiversity_lakehouse.spark import build_spark

        settings = get_settings()
        spark = build_spark("climate_h3_centers")
        try:
            cells = climate.extract_h3_centers(spark)
        finally:
            spark.stop()
        return str(climate.fetch_climate_batches(cells, settings))

    @task
    def load_climate_bronze(data_dir: str, **context) -> int:
        from biodiversity_lakehouse.ingestion import climate
        from biodiversity_lakehouse.spark import build_spark

        spark = build_spark("climate_bronze")
        try:
            return climate.write_climate_bronze(
                spark, Path(data_dir), run_id=context.get("run_id")
            )
        finally:
            spark.stop()

    @task(outlets=[CLIMATE_DATASET])
    def build_climate_silver(**context) -> dict:
        from biodiversity_lakehouse.silver import climate as silver_climate
        from biodiversity_lakehouse.spark import build_spark

        spark = build_spark("climate_silver")
        try:
            return silver_climate.build_climate_silver(spark, run_id=context.get("run_id"))
        finally:
            spark.stop()

    data_dir = fetch_climate()
    load_climate_bronze(data_dir) >> build_climate_silver()


climate_earth()
