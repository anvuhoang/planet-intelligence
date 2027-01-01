"""Maintenance DAG: Compact Iceberg Parquet files, sort Silver, and expire old snapshots."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.decorators import dag, task


@dag(
    dag_id="maintenance_iceberg",
    description="Compact Iceberg data files, rewrite manifests, and expire old snapshots",
    schedule="@monthly",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["ops", "iceberg", "maintenance"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
)
def maintenance_iceberg():
    @task
    def run_maintenance(**context) -> dict:
        from biodiversity_lakehouse.ops.iceberg_maintenance import maintain_lakehouse
        from biodiversity_lakehouse.spark import build_spark

        dag_run = context.get("dag_run")
        conf = dag_run.conf if dag_run and dag_run.conf else {}
        target_mb = int(conf.get("target_file_size_mb", 32))
        retain_last = int(conf.get("retain_last", 3))
        rewrite_all = bool(conf.get("rewrite_all", False))

        spark = build_spark("maintenance_iceberg")
        try:
            return maintain_lakehouse(
                spark,
                target_file_size_mb=target_mb,
                retain_last=retain_last,
                rewrite_all=rewrite_all,
                run_id=context.get("run_id"),
            )
        finally:
            spark.stop()

    run_maintenance()


maintenance_iceberg()
