"""Silver: làm sạch occurrence từ Bronze.

Dòng không đạt không bị xoá mà vào bảng quarantine kèm lý do (`_reject_reason`).
Dòng thiếu `species` vẫn được giữ: chúng còn dùng được để thống kê ở cấp họ, chi.
"""

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from ..ingestion.gbif import BRONZE_TABLE

SILVER_TABLE = "lake.silver.occurrence"
QUARANTINE_TABLE = "lake.silver.occurrence_quarantine"

# Khung bao Vietnam, rộng về phía đông để giữ Hoàng Sa và Trường Sa
VN_LATITUDE = (6.0, 24.0)
VN_LONGITUDE = (102.0, 118.0)
MAX_UNCERTAINTY_METERS = 10_000
MIN_YEAR = 1700


def latest_download(df: DataFrame) -> DataFrame:
    """Mỗi lần tải GBIF là một bản chụp đầy đủ, nên chỉ lấy lần tải mới nhất."""
    newest = df.orderBy(F.col("_ingested_at").desc()).select("_download_key").first()
    if newest is None:
        return df
    return df.where(F.col("_download_key") == newest["_download_key"])


def deduplicate(df: DataFrame) -> DataFrame:
    window = Window.partitionBy("gbifid").orderBy(F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(window)).where("_rn = 1").drop("_rn")


def reject_reason() -> Column:
    """Chuỗi các lý do bị loại, ngăn bằng dấu phẩy; chuỗi rỗng nghĩa là đạt."""
    lat = F.col("decimallatitude")
    lon = F.col("decimallongitude")
    year = F.col("year")
    # when() không có otherwise() trả về NULL, và concat_ws bỏ qua NULL
    return F.concat_ws(
        ",",
        F.when(lat.isNull() | lon.isNull(), "missing_coordinates"),
        F.when(~lat.between(*VN_LATITUDE) | ~lon.between(*VN_LONGITUDE), "outside_vietnam_box"),
        F.when(F.array_contains("issue", "COUNTRY_COORDINATE_MISMATCH"), "country_mismatch"),
        F.when(
            F.col("coordinateuncertaintyinmeters") > MAX_UNCERTAINTY_METERS,
            "high_uncertainty",
        ),
        F.when((year < MIN_YEAR) | (year > F.year("_ingested_at")), "invalid_year"),
    )


def split_clean_rejected(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    flagged = df.withColumn("_reject_reason", reject_reason())
    clean = (
        flagged.where(F.col("_reject_reason") == "")
        .drop("_reject_reason")
        # NULL nếu thiếu năm, tháng hoặc ngày
        .withColumn("observed_date", F.expr("make_date(year, month, day)"))
    )
    rejected = flagged.where(F.col("_reject_reason") != "")
    return clean, rejected


def count_by_reason(rejected: DataFrame) -> dict[str, int]:
    """Một dòng có nhiều lý do được tính vào từng lý do."""
    rows = (
        rejected.select(F.explode(F.split("_reject_reason", ",")).alias("reason"))
        .groupBy("reason")
        .count()
        .collect()
    )
    return {r["reason"]: r["count"] for r in rows}


def build_silver(spark: SparkSession) -> dict:
    """Dựng lại toàn bộ hai bảng Silver từ Bronze (chạy lại cho cùng kết quả)."""
    bronze = deduplicate(latest_download(spark.table(BRONZE_TABLE)))
    clean, rejected = split_clean_rejected(bronze)

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    clean.writeTo(SILVER_TABLE).using("iceberg").createOrReplace()
    rejected.writeTo(QUARANTINE_TABLE).using("iceberg").createOrReplace()

    saved_rejected = spark.table(QUARANTINE_TABLE)
    return {
        "clean_rows": spark.table(SILVER_TABLE).count(),
        "rejected_rows": saved_rejected.count(),
        "rejected_by_reason": count_by_reason(saved_rejected),
    }
