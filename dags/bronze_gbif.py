"""Bronze DAG: GBIF Download API -> Iceberg (lake.bronze.gbif_occurrence).

request_download -> wait_for_download -> fetch -> load_bronze
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.datasets import Dataset
from airflow.decorators import dag, task

BRONZE_DATASET = Dataset("iceberg://lake/bronze/gbif_occurrence")


@dag(
    dag_id="bronze_gbif",
    description="Request a country-filtered GBIF archive and load it into Bronze Iceberg",
    schedule="@monthly",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["bronze", "gbif"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
)
def bronze_gbif():
    # Lazy imports inside tasks keep Airflow scheduler DAG parsing fast

    @task
    def request_download() -> str:
        from biodiversity_lakehouse.config import get_settings
        from biodiversity_lakehouse.ingestion import gbif_download

        return gbif_download.request_download(get_settings())

    @task.sensor(poke_interval=60, timeout=60 * 60 * 3, mode="reschedule")
    def wait_for_download(key: str):
        from airflow.sensors.base import PokeReturnValue

        from biodiversity_lakehouse.ingestion import gbif_download

        info = gbif_download.get_status(key)
        status = info.get("status")
        if status in gbif_download.FAILED_STATES:
            raise gbif_download.DownloadFailed(f"Download {key} ended with status {status}")
        if status == "SUCCEEDED":
            return PokeReturnValue(is_done=True, xcom_value=info)
        return PokeReturnValue(is_done=False)

    @task
    def fetch(key: str, info: dict) -> str:
        from biodiversity_lakehouse.config import get_settings
        from biodiversity_lakehouse.ingestion import gbif_download

        return str(gbif_download.fetch_and_extract(key, info, get_settings()))

    @task(outlets=[BRONZE_DATASET])
    def load_bronze(key: str, data_path: str, **context) -> dict:
        from biodiversity_lakehouse.ingestion import gbif
        from biodiversity_lakehouse.spark import build_spark

        spark = build_spark("bronze_gbif_occurrence")
        try:
            df = gbif.read_download(spark, data_path)
            rows = gbif.write_bronze(spark, df, key, run_id=context.get("run_id"))
        finally:
            spark.stop()
        return {"table": gbif.BRONZE_TABLE, "download_key": key, "rows": rows}

    key = request_download()
    info = wait_for_download(key)
    path = fetch(key, info)
    load_bronze(key, path)


bronze_gbif()
