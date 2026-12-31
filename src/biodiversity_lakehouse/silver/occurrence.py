"""Silver: làm sạch occurrence từ Bronze, khôi phục thời gian từ eventdate và gắn lưới H3.

Dòng không đạt (hoặc bản ghi quan sát trùng lặp sinh học) không bị xoá mà vào bảng
quarantine kèm lý do (`_reject_reason`). Dòng thiếu `species` vẫn được giữ để thống kê
ở cấp họ, chi. Các bản ghi sạch được gắn mã ô lục giác H3 (`h3_res5`, `h3_res7`).
"""

from __future__ import annotations

import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from ..ingestion.gbif import BRONZE_TABLE

SILVER_TABLE = "lake.silver.occurrence"
QUARANTINE_TABLE = "lake.silver.occurrence_quarantine"

# Khung bao Việt Nam, rộng về phía đông để giữ Hoàng Sa và Trường Sa
VN_LATITUDE = (6.0, 24.0)
VN_LONGITUDE = (102.0, 118.0)
MAX_UNCERTAINTY_METERS = 10_000
MIN_YEAR = 1700
MAX_SURVEY_RANGE_DAYS = 7

# Tâm quốc gia Việt Nam phổ biến trong GeoNames / CIA World Factbook (16°10'N, 107°50'E)
VN_COUNTRY_CENTROID = (16.166667, 107.833333)
CENTROID_TOLERANCE_DEG = 0.001

SUSPICIOUS_COORD_FLAGS = (
    "ZERO_COORDINATE",
    "COORDINATE_INVALID",
    "COORDINATE_OUT_OF_RANGE",
    "PRESUMED_SWAPPED_COORDINATE",
    "COORDINATE_REPROJECTION_SUSPICIOUS",
)

H3_RES_COARSE = 5  # ~253 km2: join khí hậu (Phase 3) và bản đồ toàn quốc
H3_RES_FINE = 7    # ~5.16 km2: điểm nóng đa dạng sinh học chi tiết


def latest_download(df: DataFrame) -> DataFrame:
    """Mỗi lần tải GBIF là một bản chụp đầy đủ, nên chỉ lấy lần tải mới nhất."""
    newest = df.orderBy(F.col("_ingested_at").desc()).select("_download_key").first()
    if newest is None:
        return df
    return df.where(F.col("_download_key") == newest["_download_key"])


def deduplicate(df: DataFrame) -> DataFrame:
    """Khử trùng kỹ thuật theo khoá chính `gbifid`."""
    window = Window.partitionBy("gbifid").orderBy(F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(window)).where("_rn = 1").drop("_rn")


def _non_empty(col: Column) -> Column:
    return F.when(col != "", col)


def enrich_temporal_from_eventdate(df: DataFrame) -> DataFrame:
    """Khôi phục `observed_date`, `year`, `month`, `day` từ `eventdate` khi cột rời bị thiếu.

    Quy tắc khoa học để tránh tạo đỉnh giả vào ngày 01/01 hoặc đầu tháng khi phân tích mùa:
    - Chấp nhận `observed_date` từ ngày đơn ISO (`YYYY-MM-DD...`) hoặc đợt khảo sát ngắn
      (`YYYY-MM-DD/YYYY-MM-DD` kéo dài tối đa 7 ngày).
    - Khoảng cả tháng (`2020-03-01/2020-03-31`) chỉ khôi phục `year` và `month`, giữ
      `observed_date = NULL`.
    - Khoảng cả năm (`1866-01-01/1866-12-31`) chỉ khôi phục `year`, giữ `month` và
      `observed_date` là `NULL`.
    """
    exact_date = F.expr("make_date(year, month, day)")
    if "eventdate" not in df.columns:
        return df.withColumn("observed_date", exact_date)

    ev = F.trim(F.col("eventdate"))
    single_date = F.to_date(
        _non_empty(F.regexp_extract(ev, r"^(\d{4}-\d{2}-\d{2})(?:[T ].*)?$", 1))
    )

    start_date = F.to_date(
        _non_empty(F.regexp_extract(ev, r"^(\d{4}-\d{2}-\d{2})/(\d{4}-\d{2}-\d{2})$", 1))
    )
    end_date = F.to_date(
        _non_empty(F.regexp_extract(ev, r"^(\d{4}-\d{2}-\d{2})/(\d{4}-\d{2}-\d{2})$", 2))
    )
    span_days = F.datediff(end_date, start_date)
    short_survey_date = F.when(span_days.between(0, MAX_SURVEY_RANGE_DAYS), start_date)

    observed_date = F.coalesce(exact_date, single_date, short_survey_date)

    ev_year = _non_empty(F.regexp_extract(ev, r"^(\d{4})(?:[-/T ].*)?$", 1)).cast("int")
    ym_month = _non_empty(F.regexp_extract(ev, r"^\d{4}-(\d{2})$", 1)).cast("int")
    same_month_range = F.when(
        (span_days >= 0)
        & (F.year(start_date) == F.year(end_date))
        & (F.month(start_date) == F.month(end_date)),
        F.month(start_date),
    )

    return (
        df.withColumn("observed_date", observed_date)
        .withColumn("year", F.coalesce(F.col("year"), F.year(observed_date), ev_year))
        .withColumn(
            "month",
            F.coalesce(F.col("month"), F.month(observed_date), ym_month, same_month_range),
        )
        .withColumn("day", F.coalesce(F.col("day"), F.dayofmonth(observed_date)))
    )


def reject_reason() -> Column:
    """Chuỗi các lý do bị loại về toạ độ/thời gian, ngăn bằng dấu phẩy; rỗng nghĩa là đạt."""
    lat = F.col("decimallatitude")
    lon = F.col("decimallongitude")
    year = F.col("year")
    unc = F.col("coordinateuncertaintyinmeters")

    suspicious_flags = F.array(*[F.lit(flag) for flag in SUSPICIOUS_COORD_FLAGS])
    near_vn_centroid = (F.abs(lat - VN_COUNTRY_CENTROID[0]) <= CENTROID_TOLERANCE_DEG) & (
        F.abs(lon - VN_COUNTRY_CENTROID[1]) <= CENTROID_TOLERANCE_DEG
    )
    integer_grid_point = (
        lat.isNotNull()
        & lon.isNotNull()
        & lat.between(*VN_LATITUDE)
        & lon.between(*VN_LONGITUDE)
        & (lat == F.floor(lat))
        & (lon == F.floor(lon))
        & unc.isNull()
    )

    return F.concat_ws(
        ",",
        F.when(lat.isNull() | lon.isNull(), "missing_coordinates"),
        F.when(~lat.between(*VN_LATITUDE) | ~lon.between(*VN_LONGITUDE), "outside_vietnam_box"),
        F.when(F.array_contains("issue", "COUNTRY_COORDINATE_MISMATCH"), "country_mismatch"),
        F.when(F.arrays_overlap("issue", suspicious_flags), "invalid_coordinate_flag"),
        F.when(near_vn_centroid | integer_grid_point, "country_or_grid_centroid"),
        F.when(unc > MAX_UNCERTAINTY_METERS, "high_uncertainty"),
        F.when((year < MIN_YEAR) | (year > F.year("_ingested_at")), "invalid_year"),
    )


def _flag_biological_duplicates(flagged: DataFrame) -> DataFrame:
    """Đánh dấu bản ghi quan sát trùng lặp sinh học (cùng loài, toạ độ, ngày, người ghi).

    Chỉ xét các dòng đã đạt kiểm tra cơ bản và có đủ `species`, `observed_date`, `recordedby`
    để không làm mất bản ghi hợp lệ bởi bản ghi lỗi và không gộp nhầm các dòng khuyết thông tin.
    """
    if "recordedby" not in flagged.columns:
        return flagged

    eligible = F.coalesce(
        (F.col("_reject_reason") == "")
        & F.col("species").isNotNull()
        & (F.trim(F.col("species")) != "")
        & F.col("observed_date").isNotNull()
        & F.col("recordedby").isNotNull()
        & (F.size(F.col("recordedby")) > 0),
        F.lit(False),
    )

    bio_key = F.when(
        eligible,
        F.concat_ws(
            "|",
            F.lit("bio"),
            F.col("species"),
            F.col("decimallatitude").cast("string"),
            F.col("decimallongitude").cast("string"),
            F.col("observed_date").cast("string"),
            F.array_join(F.col("recordedby"), ","),
        ),
    ).otherwise(F.concat(F.lit("id:"), F.col("gbifid")))

    dup_window = Window.partitionBy(bio_key).orderBy(
        F.col("coordinateuncertaintyinmeters").asc_nulls_last(),
        F.col("gbifid").asc(),
    )

    return (
        flagged.withColumn("_bio_rn", F.row_number().over(dup_window))
        .withColumn(
            "_reject_reason",
            F.when(eligible & (F.col("_bio_rn") > 1), F.lit("duplicate_observation")).otherwise(
                F.col("_reject_reason")
            ),
        )
        .drop("_bio_rn")
    )


_H3_RETURN_TYPE = StructType(
    [
        StructField("h3_res5", StringType(), nullable=True),
        StructField("h3_res7", StringType(), nullable=True),
    ]
)


@F.pandas_udf(_H3_RETURN_TYPE)
def _h3_cells_udf(lat: pd.Series, lon: pd.Series) -> pd.DataFrame:
    import h3

    res5: list[str | None] = []
    res7: list[str | None] = []
    for la, lo in zip(lat, lon, strict=False):
        if pd.notna(la) and pd.notna(lo):
            c7 = h3.latlng_to_cell(float(la), float(lo), H3_RES_FINE)
            res7.append(c7)
            res5.append(h3.cell_to_parent(c7, H3_RES_COARSE))
        else:
            res7.append(None)
            res5.append(None)
    return pd.DataFrame({"h3_res5": res5, "h3_res7": res7})


def with_h3_cells(df: DataFrame) -> DataFrame:
    """Gắn mã ô lục giác H3 độ phân giải 5 (~253 km²) và 7 (~5,16 km²) trong một lần quét."""
    cells = _h3_cells_udf(F.col("decimallatitude"), F.col("decimallongitude"))
    return (
        df.withColumn("_h3", cells)
        .withColumn("h3_res5", F.col("_h3.h3_res5"))
        .withColumn("h3_res7", F.col("_h3.h3_res7"))
        .drop("_h3")
    )


def split_clean_rejected(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    enriched = enrich_temporal_from_eventdate(df)
    flagged = _flag_biological_duplicates(enriched.withColumn("_reject_reason", reject_reason()))

    clean = with_h3_cells(flagged.where(F.col("_reject_reason") == "").drop("_reject_reason"))
    rejected = flagged.where(F.col("_reject_reason") != "").drop("observed_date")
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
    """Dựng lại hai bảng Silver từ Bronze (chạy lại cho cùng kết quả)."""
    bronze = deduplicate(latest_download(spark.table(BRONZE_TABLE)))
    enriched = enrich_temporal_from_eventdate(bronze)
    flagged = _flag_biological_duplicates(
        enriched.withColumn("_reject_reason", reject_reason())
    ).persist(StorageLevel.MEMORY_AND_DISK)

    try:
        clean = with_h3_cells(flagged.where(F.col("_reject_reason") == "").drop("_reject_reason"))
        rejected = flagged.where(F.col("_reject_reason") != "").drop("observed_date")

        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
        clean.writeTo(SILVER_TABLE).using("iceberg").createOrReplace()
        rejected.writeTo(QUARANTINE_TABLE).using("iceberg").createOrReplace()
    finally:
        flagged.unpersist()

    saved_rejected = spark.table(QUARANTINE_TABLE)
    return {
        "clean_rows": spark.table(SILVER_TABLE).count(),
        "rejected_rows": saved_rejected.count(),
        "rejected_by_reason": count_by_reason(saved_rejected),
    }
