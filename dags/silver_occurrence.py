"""DAG Silver: lake.bronze.gbif_occurrence -> lake.silver.occurrence (+ quarantine)."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.decorators import dag, task


@dag(
    dag_id="silver_occurrence",
    description="Làm sạch occurrence từ Bronze, đưa dòng lỗi vào quarantine",
    schedule=None,  # chạy tay sau bronze_gbif
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["silver", "gbif"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
)
def silver_occurrence():
    @task
    def build_silver() -> dict:
        from biodiversity_lakehouse.silver import occurrence
        from biodiversity_lakehouse.spark import build_spark

        spark = build_spark("silver_occurrence")
        try:
            return occurrence.build_silver(spark)
        finally:
            spark.stop()

    build_silver()


silver_occurrence()
