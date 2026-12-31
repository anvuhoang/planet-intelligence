"""Bronze ingestion: GBIF download (Parquet) -> Iceberg.

Bronze preserves raw source records (selecting domain columns plus ingestion lineage metadata)
without filtering or mutation. Quality rules and normalization belong in Silver.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ..config import Settings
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


def read_download(spark: SparkSession, path: str) -> DataFrame:
    """Read Parquet shards from an extracted GBIF download and lowercase column names."""
    files = list_parquet_files(path)
    if not files:
        raise FileNotFoundError(f"No non-empty Parquet shards found in {path}")
    df = spark.read.parquet(*files)
    df = df.toDF(*[c.lower() for c in df.columns])
    cols = [c for c in COLUMNS if c in df.columns]
    return df.select(*cols)


def with_ingest_metadata(df: DataFrame, download_key: str) -> DataFrame:
    return (
        df.withColumn("_download_key", F.lit(download_key))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source", F.lit("gbif-download-api"))
    )


def write_bronze(spark: SparkSession, df: DataFrame, download_key: str) -> int:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    out = with_ingest_metadata(df, download_key)
    if spark.catalog.tableExists(BRONZE_TABLE):
        # Idempotent rerun: overwrite only partitions belonging to this download key
        out.writeTo(BRONZE_TABLE).overwritePartitions()
    else:
        (
            out.writeTo(BRONZE_TABLE)
            .partitionedBy(F.col("_download_key"), F.col("countrycode"))
            .create()
        )
    return spark.table(BRONZE_TABLE).where(F.col("_download_key") == download_key).count()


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
