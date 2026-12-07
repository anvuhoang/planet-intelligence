"""Bronze ingestion: GBIF download (Parquet) -> Iceberg.

Bronze giữ nguyên dữ liệu gốc (chỉ chọn cột cần thiết + thêm metadata ingest),
chưa làm sạch. Làm sạch nằm ở Silver. Việc tải file nằm ở gbif_download.py.
"""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

BRONZE_TABLE = "lake.bronze.gbif_occurrence"

# Cột GBIF dùng cho các câu hỏi nghiệp vụ (taxonomy, địa điểm, thời gian, nguồn, chất lượng)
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
    """Liệt kê các file dữ liệu thật trong thư mục download.

    GBIF chia output thành hàng nghìn mảnh không có đuôi file, trong đó có mảnh rỗng
    (0 byte). Spark dừng cả job khi gặp một file rỗng, nên phải lọc ra trước.
    """
    return sorted(
        str(p)
        for p in Path(path).rglob("*")
        if p.is_file() and p.stat().st_size > 0 and not p.name.startswith(("_", "."))
    )


def read_download(spark: SparkSession, path: str) -> DataFrame:
    """Đọc các file Parquet của một GBIF download đã giải nén.

    Tên cột được đưa về chữ thường để khớp COLUMNS dù GBIF dùng kiểu viết nào.
    """
    files = list_parquet_files(path)
    if not files:
        raise FileNotFoundError(f"Không có file Parquet nào trong {path}")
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
        # Idempotent: ghi đè đúng partition của download này, chạy lại không nhân đôi dữ liệu
        out.writeTo(BRONZE_TABLE).overwritePartitions()
    else:
        (
            out.writeTo(BRONZE_TABLE)
            .partitionedBy(F.col("_download_key"), F.col("countrycode"))
            .create()
        )
    return spark.table(BRONZE_TABLE).where(F.col("_download_key") == download_key).count()
