"""Apache Iceberg table maintenance (compaction, sorting, snapshot expiry) and benchmarks."""

from __future__ import annotations

import time
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession

from ..ingestion.gbif import BRONZE_TABLE
from ..silver.occurrence import QUARANTINE_TABLE, SILVER_TABLE
from .audit import record_run

# (table_name, sort_order) — None uses binpack without sorting
MAINTENANCE_TARGETS: tuple[tuple[str, str | None], ...] = (
    (BRONZE_TABLE, None),
    (SILVER_TABLE, "h3_res5 ASC NULLS LAST, year ASC NULLS LAST"),
    (QUARANTINE_TABLE, "_download_key ASC NULLS LAST"),
)


@dataclass(frozen=True)
class TableStats:
    table: str
    file_count: int
    record_count: int
    total_mb: float
    avg_mb: float
    min_mb: float
    max_mb: float
    snapshot_count: int


def table_stats(spark: SparkSession, table_name: str) -> TableStats:
    """Inspect Iceberg `.files` and `.snapshots` metadata tables without scanning Parquet data."""
    file_row = spark.sql(
        f"""
        SELECT
            COUNT(*) AS file_count,
            COALESCE(SUM(record_count), 0) AS record_count,
            COALESCE(SUM(file_size_in_bytes), 0) AS total_bytes,
            COALESCE(AVG(file_size_in_bytes), 0) AS avg_bytes,
            COALESCE(MIN(file_size_in_bytes), 0) AS min_bytes,
            COALESCE(MAX(file_size_in_bytes), 0) AS max_bytes
        FROM {table_name}.files
        """
    ).first()

    snap_count = spark.sql(f"SELECT COUNT(*) AS cnt FROM {table_name}.snapshots").first()["cnt"]
    mb = 1024 * 1024
    return TableStats(
        table=table_name,
        file_count=int(file_row["file_count"]),
        record_count=int(file_row["record_count"]),
        total_mb=round(float(file_row["total_bytes"]) / mb, 2),
        avg_mb=round(float(file_row["avg_bytes"]) / mb, 2),
        min_mb=round(float(file_row["min_bytes"]) / mb, 2),
        max_mb=round(float(file_row["max_bytes"]) / mb, 2),
        snapshot_count=int(snap_count),
    )


def compact_table(
    spark: SparkSession,
    table_name: str,
    *,
    target_file_size_mb: int = 32,
    sort_order: str | None = None,
    rewrite_all: bool = False,
) -> dict[str, int]:
    """Compact small Parquet files (optionally sorting) and rewrite Iceberg manifests."""
    target_bytes = target_file_size_mb * 1024 * 1024
    options = [
        f"'target-file-size-bytes', '{target_bytes}'",
        "'min-input-files', '2'",
    ]
    if rewrite_all:
        options.append("'rewrite-all', 'true'")
    options_sql = f"map({', '.join(options)})"

    if sort_order:
        row = spark.sql(
            f"""
            CALL lake.system.rewrite_data_files(
                table => '{table_name}',
                strategy => 'sort',
                sort_order => '{sort_order}',
                options => {options_sql}
            )
            """
        ).first()
    else:
        row = spark.sql(
            f"""
            CALL lake.system.rewrite_data_files(
                table => '{table_name}',
                strategy => 'binpack',
                options => {options_sql}
            )
            """
        ).first()

    spark.sql(f"CALL lake.system.rewrite_manifests('{table_name}')")
    return {
        "rewritten_data_files": int(row["rewritten_data_files_count"]),
        "added_data_files": int(row["added_data_files_count"]),
    }


def expire_snapshots(
    spark: SparkSession,
    table_name: str,
    *,
    retain_last: int = 3,
    older_than_hours: int = 1,
) -> dict[str, int]:
    """Remove expired Iceberg snapshots older than `older_than_hours`, keeping `retain_last`."""
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=older_than_hours)).strftime(
        "%Y-%m-%d %H:%M:%S"
    )
    row = spark.sql(
        f"""
        CALL lake.system.expire_snapshots(
            table => '{table_name}',
            older_than => TIMESTAMP '{cutoff}',
            retain_last => {int(retain_last)}
        )
        """
    ).first()
    return {
        "deleted_data_files": int(row["deleted_data_files_count"]),
        "deleted_manifest_files": int(row["deleted_manifest_files_count"]),
    }


def benchmark_queries(
    spark: SparkSession,
    table_name: str = SILVER_TABLE,
) -> dict[str, dict[str, float | int]]:
    """Measure latency and result counts for representative analytical queries on Silver."""
    sample_h3 = spark.sql(
        f"SELECT h3_res5 FROM {table_name} WHERE h3_res5 IS NOT NULL LIMIT 1"
    ).first()
    h3_cell = sample_h3["h3_res5"] if sample_h3 else "854143abfffffff"

    queries = {
        "point_lookup_h3": (
            f"SELECT COUNT(*), COUNT(DISTINCT canonical_species) "
            f"FROM {table_name} WHERE h3_res5 = '{h3_cell}'"
        ),
        "range_filter_year": (
            f"SELECT kingdom, COUNT(*) FROM {table_name} "
            f"WHERE year BETWEEN 2020 AND 2024 GROUP BY kingdom"
        ),
        "full_taxonomic_agg": (
            f"SELECT family, COUNT(DISTINCT canonical_species) "
            f"FROM {table_name} GROUP BY family"
        ),
    }

    results: dict[str, dict[str, float | int]] = {}
    for name, sql in queries.items():
        t0 = time.perf_counter()
        rows = spark.sql(sql).collect()
        results[name] = {
            "elapsed_seconds": round(time.perf_counter() - t0, 3),
            "result_rows": len(rows),
        }
    return results


def maintain_lakehouse(
    spark: SparkSession,
    *,
    target_file_size_mb: int = 32,
    retain_last: int = 3,
    older_than_hours: int = 1,
    rewrite_all: bool = False,
    run_id: str | None = None,
) -> dict:
    """Run compaction, manifest rewrite, and snapshot expiry across core Iceberg tables."""
    t0 = time.perf_counter()
    report: dict[str, dict] = {}
    total_records = 0

    for tbl, sort_order in MAINTENANCE_TARGETS:
        if not spark.catalog.tableExists(tbl):
            continue
        before = table_stats(spark, tbl)
        compact_res = compact_table(
            spark,
            tbl,
            target_file_size_mb=target_file_size_mb,
            sort_order=sort_order,
            rewrite_all=rewrite_all,
        )
        expire_res = expire_snapshots(
            spark,
            tbl,
            retain_last=retain_last,
            older_than_hours=older_than_hours,
        )
        after = table_stats(spark, tbl)
        total_records += after.record_count
        report[tbl] = {
            "before": asdict(before),
            "compaction": compact_res,
            "expiry": expire_res,
            "after": asdict(after),
        }

    elapsed = time.perf_counter() - t0
    record_run(
        spark,
        run_id=run_id or f"maint-{uuid.uuid4().hex[:12]}",
        pipeline_name="maintenance_iceberg",
        mode="compact_and_expire",
        input_rows=total_records,
        duration_seconds=elapsed,
    )
    return {"elapsed_seconds": round(elapsed, 3), "tables": report}
