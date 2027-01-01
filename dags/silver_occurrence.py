"""Silver DAG: lake.bronze.gbif_occurrence -> lake.silver.occurrence (+ quarantine)."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.datasets import Dataset
from airflow.decorators import dag, task

BRONZE_DATASET = Dataset("iceberg://lake/bronze/gbif_occurrence")
SILVER_DATASET = Dataset("iceberg://lake/silver/occurrence")


@dag(
    dag_id="silver_occurrence",
    description="Clean Bronze occurrences, enrich H3/taxonomy, and quarantine rejected rows",
    schedule=[BRONZE_DATASET],
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["silver", "gbif", "h3"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
)
def silver_occurrence():
    @task(outlets=[SILVER_DATASET])
    def build_silver(**context) -> dict:
        from biodiversity_lakehouse.silver import occurrence
        from biodiversity_lakehouse.spark import build_spark

        dag_run = context.get("dag_run")
        force_full = bool(dag_run.conf.get("force_full", False)) if dag_run else False
        spark = build_spark("silver_occurrence")
        try:
            return occurrence.build_silver(
                spark,
                force_full=force_full,
                run_id=context.get("run_id"),
            )
        finally:
            spark.stop()

    build_silver()


silver_occurrence()
