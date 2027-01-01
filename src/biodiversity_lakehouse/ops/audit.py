"""Pipeline run audit logging to Apache Iceberg (`lake.ops.pipeline_runs`)."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

RUNS_TABLE = "lake.ops.pipeline_runs"

RUNS_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), nullable=False),
        StructField("pipeline_name", StringType(), nullable=False),
        StructField("download_key", StringType(), nullable=True),
        StructField("mode", StringType(), nullable=False),
        StructField("input_rows", LongType(), nullable=False),
        StructField("inserted_rows", LongType(), nullable=False),
        StructField("updated_rows", LongType(), nullable=False),
        StructField("deleted_rows", LongType(), nullable=False),
        StructField("quarantined_rows", LongType(), nullable=False),
        StructField("duration_seconds", DoubleType(), nullable=False),
        StructField("status", StringType(), nullable=False),
    ]
)


def record_run(
    spark: SparkSession,
    *,
    run_id: str,
    pipeline_name: str,
    mode: str,
    input_rows: int = 0,
    inserted_rows: int = 0,
    updated_rows: int = 0,
    deleted_rows: int = 0,
    quarantined_rows: int = 0,
    duration_seconds: float = 0.0,
    status: str = "SUCCESS",
    download_key: str | None = None,
) -> None:
    """Append a single pipeline execution audit record to `lake.ops.pipeline_runs`."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.ops")
    row = [
        (
            run_id,
            pipeline_name,
            download_key,
            mode,
            int(input_rows),
            int(inserted_rows),
            int(updated_rows),
            int(deleted_rows),
            int(quarantined_rows),
            round(float(duration_seconds), 3),
            status,
        )
    ]
    df = spark.createDataFrame(row, schema=RUNS_SCHEMA).withColumn(
        "recorded_at", F.current_timestamp()
    )
    if spark.catalog.tableExists(RUNS_TABLE):
        df.writeTo(RUNS_TABLE).append()
    else:
        df.writeTo(RUNS_TABLE).using("iceberg").create()
