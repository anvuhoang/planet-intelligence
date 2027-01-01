import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession

from biodiversity_lakehouse.ops import audit
from biodiversity_lakehouse.ops import iceberg_maintenance as maint
from biodiversity_lakehouse.spark import ICEBERG


@pytest.fixture(scope="module")
def iceberg_spark(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("maint_wh")
    session = (
        SparkSession.builder.master("local[1]")
        .appName("test-iceberg-maintenance")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.jars.packages", ICEBERG)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "hadoop")
        .config("spark.sql.catalog.lake.warehouse", str(warehouse))
        .getOrCreate()
    )
    yield session
    session.stop()


def test_compact_sort_and_expire_snapshots(iceberg_spark, monkeypatch):
    silver_tbl = "lake.silver.test_maint_occ"
    runs_tbl = "lake.ops.test_maint_runs"

    monkeypatch.setattr(maint, "MAINTENANCE_TARGETS", ((silver_tbl, "h3_res5 ASC, year ASC"),))
    monkeypatch.setattr(audit, "RUNS_TABLE", runs_tbl)

    iceberg_spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")

    schema = (
        "gbifid string, kingdom string, family string, canonical_species string, "
        "h3_res5 string, year int"
    )
    for i, (h3_cell, yr) in enumerate(
        [
            ("854143abfffffff", 2023),
            ("85411cb7fffffff", 2021),
            ("8565b013fffffff", 2024),
            ("854143abfffffff", 2022),
        ]
    ):
        df = iceberg_spark.createDataFrame(
            [(str(i), "Animalia", "Pycnonotidae", f"Species {i}", h3_cell, yr)],
            schema,
        )
        if i == 0:
            df.writeTo(silver_tbl).using("iceberg").createOrReplace()
        else:
            df.writeTo(silver_tbl).append()

    before = maint.table_stats(iceberg_spark, silver_tbl)
    assert before.file_count == 4
    assert before.snapshot_count == 4
    assert before.record_count == 4

    report = maint.maintain_lakehouse(
        iceberg_spark,
        target_file_size_mb=32,
        retain_last=2,
        older_than_hours=0,
        rewrite_all=True,
        run_id="maint-test-1",
    )
    tbl_report = report["tables"][silver_tbl]
    assert tbl_report["compaction"]["rewritten_data_files"] == 4
    assert tbl_report["compaction"]["added_data_files"] == 1
    assert tbl_report["after"]["file_count"] == 1
    assert tbl_report["after"]["record_count"] == 4
    assert tbl_report["after"]["snapshot_count"] <= 2

    bench = maint.benchmark_queries(iceberg_spark, table_name=silver_tbl)
    assert set(bench.keys()) == {"point_lookup_h3", "range_filter_year", "full_taxonomic_agg"}
    assert bench["full_taxonomic_agg"]["result_rows"] == 1

    runs = iceberg_spark.table(runs_tbl).collect()
    assert len(runs) == 1
    assert runs[0]["pipeline_name"] == "maintenance_iceberg"
