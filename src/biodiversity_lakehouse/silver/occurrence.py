"""Silver: clean Bronze occurrences, normalize taxonomy, validate borders, and attach H3 cells.

Rejected records and secondary biological duplicates are never silently dropped; they are
written to `lake.silver.occurrence_quarantine` with comma-separated `_reject_reason` codes.
Records missing a species binomial are retained for genus/family-level aggregation.
Clean records are enriched with normalized taxonomy, recovered event dates, and H3 cells
(`h3_res5`, `h3_res7`).
"""

from __future__ import annotations

import time
import uuid

import numpy as np
import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, BooleanType, StringType, StructField, StructType

from ..ingestion.gbif import BRONZE_TABLE
from ..ops.audit import record_run
from .boundaries import is_in_foreign_territory

SILVER_TABLE = "lake.silver.occurrence"
QUARANTINE_TABLE = "lake.silver.occurrence_quarantine"

# Coarse bounding box covering mainland Vietnam plus Hoang Sa and Truong Sa archipelagos
VN_LATITUDE = (6.0, 24.0)
VN_LONGITUDE = (102.0, 118.0)
MAX_UNCERTAINTY_METERS = 10_000
MIN_YEAR = 1700
MAX_SURVEY_RANGE_DAYS = 7

# Known administrative centroids often assigned lazily to imprecise legacy specimens
ADMIN_CENTROIDS: tuple[tuple[float, float], ...] = (
    (16.166667, 107.833333),  # Vietnam national centroid (GeoNames / CIA World Factbook)
    (21.033333, 105.850000),  # Hanoi legacy gazetteer centroid
    (10.750000, 106.666667),  # Ho Chi Minh City legacy gazetteer centroid
    (16.067780, 108.220830),  # Da Nang administrative centroid
    (16.463710, 107.590870),  # Hue administrative centroid
)
CENTROID_TOLERANCE_DEG = 0.001

SUSPICIOUS_COORD_FLAGS = (
    "ZERO_COORDINATE",
    "COORDINATE_INVALID",
    "COORDINATE_OUT_OF_RANGE",
    "PRESUMED_SWAPPED_COORDINATE",
    "COORDINATE_REPROJECTION_SUSPICIOUS",
)

SPECIES_LEVEL_RANKS = ("SPECIES", "SUBSPECIES", "VARIETY", "FORM")

H3_RES_COARSE = 5  # ~253 km2: regional choropleths and Phase 3 climate joins
H3_RES_FINE = 7    # ~5.16 km2: fine-grained biodiversity hotspot analysis

_SPATIAL_RETURN_TYPE = StructType(
    [
        StructField("in_foreign_land", BooleanType(), nullable=True),
        StructField("h3_res5", StringType(), nullable=True),
        StructField("h3_res7", StringType(), nullable=True),
    ]
)


def latest_download(df: DataFrame) -> DataFrame:
    """Select only the most recently ingested GBIF snapshot."""
    newest = df.orderBy(F.col("_ingested_at").desc()).select("_download_key").first()
    if newest is None:
        return df
    return df.where(F.col("_download_key") == newest["_download_key"])


def deduplicate(df: DataFrame) -> DataFrame:
    """Technical primary-key deduplication by `gbifid`."""
    window = Window.partitionBy("gbifid").orderBy(F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(window)).where("_rn = 1").drop("_rn")


def _non_empty(col: Column) -> Column:
    return F.when(col != "", col)


def normalize_taxonomy(df: DataFrame) -> DataFrame:
    """Standardize taxonomic ranks, casing, accepted binomials, and synonym flags."""
    out = df
    for rank_col in ("kingdom", "phylum", "class", "order", "family", "genus"):
        if rank_col in out.columns:
            cleaned = _non_empty(F.trim(F.col(rank_col)))
            out = out.withColumn(rank_col, F.initcap(F.lower(cleaned)))

    if "taxonrank" in out.columns:
        out = out.withColumn("taxonrank", F.upper(_non_empty(F.trim(F.col("taxonrank")))))

    raw_species = (
        _non_empty(F.trim(F.col("species"))) if "species" in out.columns else F.lit(None)
    )
    sci_binomial = (
        _non_empty(
            F.regexp_extract(F.trim(F.col("scientificname")), r"^([A-Z][a-z-]+ [a-z-]+)", 1)
        )
        if "scientificname" in out.columns
        else F.lit(None)
    )
    fallback_species = (
        F.when(F.col("taxonrank").isin(*SPECIES_LEVEL_RANKS), sci_binomial)
        if "taxonrank" in out.columns
        else sci_binomial
    )

    chosen = F.coalesce(raw_species, fallback_species)
    parts = F.split(chosen, r"\s+")
    canonical_species = F.when(
        chosen.isNotNull() & (F.size(parts) >= 2),
        F.concat_ws(" ", F.initcap(parts[0]), F.lower(parts[1])),
    ).otherwise(chosen)

    if "species" in out.columns:
        out = out.withColumn("species", canonical_species)
    out = out.withColumn("canonical_species", canonical_species)

    has_keys = {"taxonkey", "specieskey"} <= set(out.columns)
    key_differs = (
        _non_empty(F.trim(F.col("taxonkey").cast("string"))).isNotNull()
        & _non_empty(F.trim(F.col("specieskey").cast("string"))).isNotNull()
        & (F.trim(F.col("taxonkey").cast("string")) != F.trim(F.col("specieskey").cast("string")))
        if has_keys
        else F.lit(False)
    )
    name_differs = (
        sci_binomial.isNotNull()
        & canonical_species.isNotNull()
        & (sci_binomial != canonical_species)
    )
    is_infraspecific = (
        F.col("taxonrank").isin("SUBSPECIES", "VARIETY", "FORM")
        if "taxonrank" in out.columns
        else F.lit(False)
    )
    out = out.withColumn(
        "is_synonym_or_infraspecific",
        F.coalesce(key_differs | name_differs | is_infraspecific, F.lit(False)),
    )
    return out


def enrich_temporal_from_eventdate(df: DataFrame) -> DataFrame:
    """Recover `observed_date`, `year`, `month`, `day` from `eventdate` when fields are missing.

    To avoid artificial January-1 or month-start spikes in seasonal analyses:
    - Full `observed_date` is recovered only from single ISO dates (`YYYY-MM-DD...`) or short
      multi-day field surveys (`YYYY-MM-DD/YYYY-MM-DD` spanning at most 7 days).
    - Whole-month intervals (`1887-03-01/1887-03-31`) recover `year` and `month` only.
    - Whole-year intervals (`1866-01-01/1866-12-31`) recover `year` only.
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


@F.pandas_udf(_SPATIAL_RETURN_TYPE)
def _evaluate_spatial_udf(lat: pd.Series, lon: pd.Series) -> pd.DataFrame:
    import h3

    lat_arr = pd.to_numeric(lat, errors="coerce").to_numpy(dtype=np.float64, na_value=np.nan)
    lon_arr = pd.to_numeric(lon, errors="coerce").to_numpy(dtype=np.float64, na_value=np.nan)

    in_box = (
        np.isfinite(lat_arr)
        & np.isfinite(lon_arr)
        & (lat_arr >= VN_LATITUDE[0])
        & (lat_arr <= VN_LATITUDE[1])
        & (lon_arr >= VN_LONGITUDE[0])
        & (lon_arr <= VN_LONGITUDE[1])
    )

    foreign = np.zeros(len(lat_arr), dtype=bool)
    if in_box.any():
        foreign[in_box] = is_in_foreign_territory(lon_arr[in_box], lat_arr[in_box])

    res5: list[str | None] = [None] * len(lat_arr)
    res7: list[str | None] = [None] * len(lat_arr)
    valid_clean = in_box & (~foreign)
    for idx in np.flatnonzero(valid_clean):
        c7 = h3.latlng_to_cell(float(lat_arr[idx]), float(lon_arr[idx]), H3_RES_FINE)
        res7[idx] = c7
        res5[idx] = h3.cell_to_parent(c7, H3_RES_COARSE)

    return pd.DataFrame({"in_foreign_land": foreign, "h3_res5": res5, "h3_res7": res7})


def reject_reason(in_foreign_col: Column) -> Column:
    """Build comma-separated quality rejection reasons; an empty string indicates a valid row."""
    lat = F.col("decimallatitude")
    lon = F.col("decimallongitude")
    year = F.col("year")
    unc = F.col("coordinateuncertaintyinmeters")

    suspicious_flags = F.array(*[F.lit(flag) for flag in SUSPICIOUS_COORD_FLAGS])

    near_national_centroid = (F.abs(lat - ADMIN_CENTROIDS[0][0]) <= CENTROID_TOLERANCE_DEG) & (
        F.abs(lon - ADMIN_CENTROIDS[0][1]) <= CENTROID_TOLERANCE_DEG
    )
    near_provincial_centroid = F.lit(False)
    for c_lat, c_lon in ADMIN_CENTROIDS[1:]:
        near_provincial_centroid = near_provincial_centroid | (
            (F.abs(lat - c_lat) <= CENTROID_TOLERANCE_DEG)
            & (F.abs(lon - c_lon) <= CENTROID_TOLERANCE_DEG)
            & unc.isNull()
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
        F.when(in_foreign_col, "outside_vietnam_border"),
        F.when(F.array_contains("issue", "COUNTRY_COORDINATE_MISMATCH"), "country_mismatch"),
        F.when(F.arrays_overlap("issue", suspicious_flags), "invalid_coordinate_flag"),
        F.when(
            near_national_centroid | near_provincial_centroid | integer_grid_point,
            "country_or_grid_centroid",
        ),
        F.when(unc > MAX_UNCERTAINTY_METERS, "high_uncertainty"),
        F.when((year < MIN_YEAR) | (year > F.year("_ingested_at")), "invalid_year"),
    )


def _flag_biological_duplicates(flagged: DataFrame) -> DataFrame:
    """Flag secondary biological duplicates (same species, coordinates, date, and observer)."""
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


def _prepare_flagged(df: DataFrame) -> DataFrame:
    normalized = enrich_temporal_from_eventdate(normalize_taxonomy(df))
    with_spatial = normalized.withColumn(
        "_spatial",
        _evaluate_spatial_udf(F.col("decimallatitude"), F.col("decimallongitude")),
    )
    flagged = with_spatial.withColumn(
        "_reject_reason", reject_reason(F.col("_spatial.in_foreign_land"))
    )
    return _flag_biological_duplicates(flagged)


def _extract_clean_and_rejected(flagged: DataFrame) -> tuple[DataFrame, DataFrame]:
    clean = (
        flagged.where(F.col("_reject_reason") == "")
        .withColumn("h3_res5", F.col("_spatial.h3_res5"))
        .withColumn("h3_res7", F.col("_spatial.h3_res7"))
        .drop("_spatial", "_reject_reason")
    )
    rejected = flagged.where(F.col("_reject_reason") != "").drop(
        "_spatial", "observed_date", "canonical_species", "is_synonym_or_infraspecific"
    )
    return clean, rejected


def split_clean_rejected(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    return _extract_clean_and_rejected(_prepare_flagged(df))


def count_by_reason(rejected: DataFrame) -> dict[str, int]:
    """Count rejected rows per reason (a row with multiple reasons increments each reason)."""
    rows = (
        rejected.select(F.explode(F.split("_reject_reason", ",")).alias("reason"))
        .groupBy("reason")
        .count()
        .collect()
    )
    return {r["reason"]: r["count"] for r in rows}


def snapshot_keys(df: DataFrame) -> list[str]:
    """Return distinct `_download_key` values ordered from newest to oldest."""
    rows = (
        df.groupBy("_download_key")
        .agg(F.max("_ingested_at").alias("_latest"))
        .orderBy(F.col("_latest").desc())
        .select("_download_key")
        .collect()
    )
    return [r["_download_key"] for r in rows if r["_download_key"] is not None]


def row_content_hash(df: DataFrame) -> Column:
    """Deterministic SHA-256 hash over domain columns (excluding ingestion metadata)."""
    meta_cols = {"_download_key", "_ingested_at", "_source"}
    parts: list[Column] = []
    for field in sorted(df.schema.fields, key=lambda f: f.name):
        if field.name in meta_cols:
            continue
        col = F.col(field.name)
        if isinstance(field.dataType, ArrayType):
            expr = F.coalesce(F.array_join(col.cast("array<string>"), ","), F.lit(""))
        else:
            expr = F.coalesce(col.cast("string"), F.lit(""))
        parts.append(expr)
    return F.sha2(F.concat_ws("|", *parts), 256)


def compute_incremental_delta(
    prev_df: DataFrame,
    curr_df: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Compare two deduplicated Bronze snapshots into `(to_upsert, to_delete)` DataFrames.

    - `to_upsert` contains rows from `curr_df` that are new or whose domain content changed,
      annotated with `_is_update` (True for modified rows, False for newly inserted rows).
    - `to_delete` contains `gbifid` values present in `prev_df` but absent from `curr_df`.
    """
    prev_hashed = deduplicate(prev_df).select(
        "gbifid", row_content_hash(prev_df).alias("_prev_hash")
    )
    curr_dedup = deduplicate(curr_df).withColumn("_curr_hash", row_content_hash(curr_df))

    joined = curr_dedup.join(prev_hashed, on="gbifid", how="left")
    to_upsert = (
        joined.where(F.col("_prev_hash").isNull() | (F.col("_curr_hash") != F.col("_prev_hash")))
        .withColumn("_is_update", F.col("_prev_hash").isNotNull())
        .drop("_curr_hash", "_prev_hash")
    )
    to_delete = prev_hashed.join(curr_dedup.select("gbifid"), on="gbifid", how="left_anti").select(
        "gbifid"
    )
    return to_upsert, to_delete


def _merge_view(spark: SparkSession, view_name: str, target_table: str) -> None:
    spark.sql(
        f"""
        MERGE INTO {target_table} AS t
        USING {view_name} AS s
        ON t.gbifid = s.gbifid
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def _delete_matching(spark: SparkSession, view_name: str, target_table: str) -> None:
    spark.sql(
        f"""
        MERGE INTO {target_table} AS t
        USING {view_name} AS s
        ON t.gbifid = s.gbifid
        WHEN MATCHED THEN DELETE
        """
    )


def merge_silver_incremental(
    spark: SparkSession,
    prev_df: DataFrame,
    curr_df: DataFrame,
    *,
    latest_key: str,
    run_id: str | None = None,
) -> dict:
    """Incrementally update Silver clean and quarantine tables using Iceberg `MERGE INTO`."""
    t0 = time.perf_counter()
    to_upsert, to_delete = compute_incremental_delta(prev_df, curr_df)
    to_upsert = to_upsert.persist(StorageLevel.MEMORY_AND_DISK)
    to_delete = to_delete.persist(StorageLevel.MEMORY_AND_DISK)

    try:
        upsert_count = to_upsert.count()
        delete_count = to_delete.count()
        updated_count = to_upsert.where(F.col("_is_update")).count() if upsert_count else 0
        inserted_count = upsert_count - updated_count

        if delete_count > 0:
            to_delete.createOrReplaceTempView("_silver_deleted")
            _delete_matching(spark, "_silver_deleted", SILVER_TABLE)
            _delete_matching(spark, "_silver_deleted", QUARANTINE_TABLE)

        if upsert_count > 0:
            flagged = _prepare_flagged(to_upsert.drop("_is_update")).persist(
                StorageLevel.MEMORY_AND_DISK
            )
            try:
                clean, rejected = _extract_clean_and_rejected(flagged)
                clean_count = clean.count()
                rejected_count = rejected.count()

                if clean_count > 0:
                    clean.createOrReplaceTempView("_silver_clean_delta")
                    _merge_view(spark, "_silver_clean_delta", SILVER_TABLE)
                    _delete_matching(spark, "_silver_clean_delta", QUARANTINE_TABLE)

                if rejected_count > 0:
                    rejected.createOrReplaceTempView("_silver_rejected_delta")
                    _merge_view(spark, "_silver_rejected_delta", QUARANTINE_TABLE)
                    _delete_matching(spark, "_silver_rejected_delta", SILVER_TABLE)
            finally:
                flagged.unpersist()
    finally:
        to_upsert.unpersist()
        to_delete.unpersist()

    saved_rejected = spark.table(QUARANTINE_TABLE)
    clean_total = spark.table(SILVER_TABLE).count()
    rejected_total = saved_rejected.count()
    elapsed = time.perf_counter() - t0

    record_run(
        spark,
        run_id=run_id or f"silver-{uuid.uuid4().hex[:12]}",
        pipeline_name="silver_occurrence",
        download_key=latest_key,
        mode="incremental",
        input_rows=upsert_count + delete_count,
        inserted_rows=inserted_count,
        updated_rows=updated_count,
        deleted_rows=delete_count,
        quarantined_rows=rejected_total,
        duration_seconds=elapsed,
    )
    return {
        "mode": "incremental",
        "download_key": latest_key,
        "inserted_rows": inserted_count,
        "updated_rows": updated_count,
        "deleted_rows": delete_count,
        "clean_rows": clean_total,
        "rejected_rows": rejected_total,
        "rejected_by_reason": count_by_reason(saved_rejected),
    }


def build_silver(
    spark: SparkSession,
    *,
    force_full: bool = False,
    run_id: str | None = None,
) -> dict:
    """Update Silver clean and quarantine Iceberg tables incrementally or via full rebuild."""
    bronze_all = spark.table(BRONZE_TABLE)
    keys = snapshot_keys(bronze_all)

    if (
        not force_full
        and len(keys) >= 2
        and spark.catalog.tableExists(SILVER_TABLE)
        and spark.catalog.tableExists(QUARANTINE_TABLE)
    ):
        latest_key, prev_key = keys[0], keys[1]
        return merge_silver_incremental(
            spark,
            bronze_all.where(F.col("_download_key") == prev_key),
            bronze_all.where(F.col("_download_key") == latest_key),
            latest_key=latest_key,
            run_id=run_id,
        )

    t0 = time.perf_counter()
    latest_key = keys[0] if keys else None
    bronze = deduplicate(
        bronze_all.where(F.col("_download_key") == latest_key) if latest_key else bronze_all
    )
    input_rows = bronze.count()
    flagged = _prepare_flagged(bronze).persist(StorageLevel.MEMORY_AND_DISK)

    try:
        clean, rejected = _extract_clean_and_rejected(flagged)
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
        clean.writeTo(SILVER_TABLE).using("iceberg").createOrReplace()
        rejected.writeTo(QUARANTINE_TABLE).using("iceberg").createOrReplace()
    finally:
        flagged.unpersist()

    saved_rejected = spark.table(QUARANTINE_TABLE)
    clean_total = spark.table(SILVER_TABLE).count()
    rejected_total = saved_rejected.count()
    elapsed = time.perf_counter() - t0

    record_run(
        spark,
        run_id=run_id or f"silver-{uuid.uuid4().hex[:12]}",
        pipeline_name="silver_occurrence",
        download_key=latest_key,
        mode="full",
        input_rows=input_rows,
        inserted_rows=clean_total,
        quarantined_rows=rejected_total,
        duration_seconds=elapsed,
    )
    return {
        "mode": "full",
        "download_key": latest_key,
        "clean_rows": clean_total,
        "rejected_rows": rejected_total,
        "rejected_by_reason": count_by_reason(saved_rejected),
    }
