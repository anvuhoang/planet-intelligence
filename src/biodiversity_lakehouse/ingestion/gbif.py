"""Bronze ingestion: GBIF download (Parquet) -> Iceberg.

Bronze preserves raw source records (selecting domain columns plus ingestion lineage metadata)
without filtering or mutation. Quality rules and normalization belong in Silver.
"""

from __future__ import annotations

import time
import uuid
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ..config import Settings
from ..ops.audit import record_run
from . import gbif_download

BRONZE_TABLE = "lake.bronze.gbif_occurrence"

COLUMNS = [
    "gbifid",
    "datasetkey",
    "occurrenceid",
    "kingdom",
    "phylum",
    "class",
    "order",
    "family",
    "genus",
    "species",
    "scientificname",
    "taxonkey",
    "specieskey",
    "taxonrank",
    "countrycode",
    "stateprovince",
    "decimallatitude",
    "decimallongitude",
    "coordinateuncertaintyinmeters",
    "eventdate",
    "year",
    "month",
    "day",
    "basisofrecord",
    "individualcount",
    "issue",
    "license",
    "institutioncode",
    "recordedby",
]

# Explicit fallback types when an upstream export drops an expected column
COLUMN_TYPES: dict[str, str] = {
    "decimallatitude": "double",
    "decimallongitude": "double",
    "coordinateuncertaintyinmeters": "double",
    "year": "int",
    "month": "int",
    "day": "int",
    "individualcount": "int",
    "issue": "array<string>",
    "recordedby": "array<string>",
}


def list_parquet_files(path: str) -> list[str]:
    """List non-empty data shards inside an extracted GBIF download directory.

    GBIF splits output across extensionless shards that occasionally include 0-byte empty files.
    Spark aborts schema inference on empty Parquet files, so they must be excluded upfront.
    """
    return sorted(
        str(p)
        for p in Path(path).rglob("*")
        if p.is_file() and p.stat().st_size > 0 and not p.name.startswith(("_", "."))
    )


def align_bronze_columns(df: DataFrame, *, include_extras: bool = False) -> DataFrame:
    """Lowercase column names and backfill any missing expected `COLUMNS` as typed NULLs."""
    lowered = df.toDF(*[c.lower() for c in df.columns])
    existing = set(lowered.columns)
    projected = [
        F.col(c) if c in existing else F.lit(None).cast(COLUMN_TYPES.get(c, "string")).alias(c)
        for c in COLUMNS
    ]
    if include_extras:
        extras = [F.col(c) for c in lowered.columns if c not in COLUMNS]
        return lowered.select(*projected, *extras)
    return lowered.select(*projected)


def read_download(spark: SparkSession, path: str) -> DataFrame:
    """Read Parquet shards from an extracted GBIF download with schema evolution support."""
    files = list_parquet_files(path)
    if not files:
        raise FileNotFoundError(f"No non-empty Parquet shards found in {path}")
    df = spark.read.option("mergeSchema", "true").parquet(*files)
    return align_bronze_columns(df)


def with_ingest_metadata(df: DataFrame, download_key: str) -> DataFrame:
    return (
        df.withColumn("_download_key", F.lit(download_key))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source", F.lit("gbif-download-api"))
    )


def write_bronze(
    spark: SparkSession,
    df: DataFrame,
    download_key: str,
    *,
    run_id: str | None = None,
) -> int:
    t0 = time.perf_counter()
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    out = with_ingest_metadata(df, download_key)
    if spark.catalog.tableExists(BRONZE_TABLE):
        # Allow Iceberg schema evolution if new columns are added to COLUMNS
        spark.sql(
            f"ALTER TABLE {BRONZE_TABLE} "
            "SET TBLPROPERTIES ('write.spark.accept-any-schema'='true')"
        )
        out.writeTo(BRONZE_TABLE).option("mergeSchema", "true").overwritePartitions()
    else:
        (
            out.writeTo(BRONZE_TABLE)
            .partitionedBy(F.col("_download_key"), F.col("countrycode"))
            .create()
        )
    rows = spark.table(BRONZE_TABLE).where(F.col("_download_key") == download_key).count()
    record_run(
        spark,
        run_id=run_id or f"bronze-{uuid.uuid4().hex[:12]}",
        pipeline_name="bronze_gbif",
        download_key=download_key,
        mode="partition_overwrite",
        input_rows=rows,
        inserted_rows=rows,
        duration_seconds=time.perf_counter() - t0,
    )
    return rows


class GbifIngestionSource:
    """IngestionSource adapter for synchronous GBIF archive ingestion."""

    name = "gbif"
    bronze_table = BRONZE_TABLE

    def fetch(self, settings: Settings) -> Path:
        key = gbif_download.request_download(settings)
        info = gbif_download.wait_until_ready(key, settings)
        return gbif_download.fetch_and_extract(key, info, settings)

    def load_bronze(self, spark: SparkSession, data_path: Path) -> int:
        df = read_download(spark, str(data_path))
        return write_bronze(spark, df, data_path.name)
