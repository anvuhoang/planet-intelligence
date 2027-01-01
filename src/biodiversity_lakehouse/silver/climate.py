"""Silver: validate daily climate observations and aggregate to monthly H3 cells."""

from __future__ import annotations

import time
import uuid

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from ..ingestion.climate import CLIMATE_BRONZE_TABLE
from ..ops.audit import record_run

CLIMATE_SILVER_TABLE = "lake.silver.climate_monthly"
CLIMATE_QUARANTINE_TABLE = "lake.silver.climate_quarantine"

MIN_VALID_TEMP_C = -5.0
MAX_VALID_TEMP_C = 50.0
RAINY_DAY_THRESHOLD_MM = 1.0


def climate_reject_reason() -> Column:
    """Comma-separated quality rejection reasons for daily climate rows; empty means valid."""
    temp = F.col("temp_mean_c")
    precip = F.col("precip_sum_mm")
    dt = F.col("observed_date")
    return F.concat_ws(
        ",",
        F.when(dt.isNull(), "invalid_date"),
        F.when(temp.isNull() | precip.isNull(), "missing_weather_values"),
        F.when((temp < MIN_VALID_TEMP_C) | (temp > MAX_VALID_TEMP_C), "invalid_temperature"),
        F.when(precip < 0.0, "negative_precipitation"),
    )


def deduplicate_daily(df: DataFrame) -> DataFrame:
    window = Window.partitionBy("h3_res5", "observed_date").orderBy(F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(window)).where("_rn = 1").drop("_rn")


def aggregate_monthly(clean_daily: DataFrame) -> DataFrame:
    """Aggregate validated daily weather to `(h3_res5, year, month)` grain."""
    return (
        clean_daily.withColumn("year", F.year("observed_date"))
        .withColumn("month", F.month("observed_date"))
        .groupBy("h3_res5", "year", "month")
        .agg(
            F.round(F.avg("temp_mean_c"), 2).alias("avg_temp_c"),
            F.round(F.min("temp_mean_c"), 2).alias("min_temp_c"),
            F.round(F.max("temp_mean_c"), 2).alias("max_temp_c"),
            F.round(F.sum("precip_sum_mm"), 2).alias("total_precip_mm"),
            F.sum(F.when(F.col("precip_sum_mm") >= RAINY_DAY_THRESHOLD_MM, 1).otherwise(0))
            .cast("int")
            .alias("rainy_days"),
            F.count("*").cast("int").alias("valid_days"),
        )
        .withColumn("_updated_at", F.current_timestamp())
    )


def split_and_aggregate(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    flagged = deduplicate_daily(df).withColumn("_reject_reason", climate_reject_reason())
    clean_daily = flagged.where(F.col("_reject_reason") == "").drop("_reject_reason")
    rejected = flagged.where(F.col("_reject_reason") != "")
    return aggregate_monthly(clean_daily), rejected


def build_climate_silver(spark: SparkSession, *, run_id: str | None = None) -> dict:
    """Build `lake.silver.climate_monthly` and `lake.silver.climate_quarantine` from Bronze."""
    t0 = time.perf_counter()
    bronze = spark.table(CLIMATE_BRONZE_TABLE)
    input_rows = bronze.count()

    flagged = (
        deduplicate_daily(bronze)
        .withColumn("_reject_reason", climate_reject_reason())
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    try:
        clean_daily = flagged.where(F.col("_reject_reason") == "").drop("_reject_reason")
        rejected = flagged.where(F.col("_reject_reason") != "")
        monthly = aggregate_monthly(clean_daily)

        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
        monthly.writeTo(CLIMATE_SILVER_TABLE).using("iceberg").createOrReplace()
        rejected.writeTo(CLIMATE_QUARANTINE_TABLE).using("iceberg").createOrReplace()
    finally:
        flagged.unpersist()

    monthly_rows = spark.table(CLIMATE_SILVER_TABLE).count()
    quarantined_rows = spark.table(CLIMATE_QUARANTINE_TABLE).count()
    elapsed = time.perf_counter() - t0

    record_run(
        spark,
        run_id=run_id or f"climate-silver-{uuid.uuid4().hex[:12]}",
        pipeline_name="climate_silver",
        mode="full",
        input_rows=input_rows,
        inserted_rows=monthly_rows,
        quarantined_rows=quarantined_rows,
        duration_seconds=elapsed,
    )
    return {
        "input_daily_rows": input_rows,
        "monthly_rows": monthly_rows,
        "quarantined_daily_rows": quarantined_rows,
        "duration_seconds": round(elapsed, 2),
    }
