from datetime import datetime

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("h3")

from pyspark.sql import SparkSession

from biodiversity_lakehouse.ingestion.gbif import COLUMNS, align_bronze_columns
from biodiversity_lakehouse.ops import audit
from biodiversity_lakehouse.silver import occurrence as silver
from biodiversity_lakehouse.spark import ICEBERG

SCHEMA = (
    "gbifid string, kingdom string, family string, species string, scientificname string, "
    "taxonkey string, specieskey string, taxonrank string, "
    "decimallatitude double, decimallongitude double, "
    "coordinateuncertaintyinmeters double, eventdate string, year int, month int, day int, "
    "individualcount int, issue array<string>, recordedby array<string>, "
    "_download_key string, _ingested_at timestamp, _source string"
)


@pytest.fixture(scope="module")
def iceberg_spark(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("iceberg_wh")
    session = (
        SparkSession.builder.master("local[1]")
        .appName("test-incremental-iceberg")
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


def make_row(gbifid: str, **kw):
    base = {
        "gbifid": gbifid,
        "kingdom": "Animalia",
        "family": "Pycnonotidae",
        "species": "Pycnonotus jocosus",
        "scientificname": "Pycnonotus jocosus (Linnaeus, 1758)",
        "taxonkey": "2486534",
        "specieskey": "2486534",
        "taxonrank": "SPECIES",
        "decimallatitude": 21.0285,
        "decimallongitude": 105.8542,
        "coordinateuncertaintyinmeters": 50.0,
        "eventdate": "2024-05-12",
        "year": 2024,
        "month": 5,
        "day": 12,
        "individualcount": 1,
        "issue": [],
        "recordedby": ["Observer A"],
        "_download_key": "k1",
        "_ingested_at": datetime(2026, 1, 1, 12),
        "_source": "gbif-download-api",
    }
    return base | kw


def test_align_bronze_columns_handles_dropped_and_added_columns(iceberg_spark):
    df = iceberg_spark.createDataFrame(
        [("1", "VN", 2024, "extra_val")],
        "gbifId string, countryCode string, YEAR int, new_upstream_col string",
    )
    aligned = align_bronze_columns(df)
    assert set(COLUMNS) == set(aligned.columns)
    row = aligned.collect()[0]
    assert row["gbifid"] == "1"
    assert row["year"] == 2024
    assert row["decimallatitude"] is None

    aligned_with_extras = align_bronze_columns(df, include_extras=True)
    assert "new_upstream_col" in aligned_with_extras.columns


def test_compute_incremental_delta_detects_inserts_updates_and_deletes(iceberg_spark):
    prev_df = iceberg_spark.createDataFrame(
        [make_row("same"), make_row("changed"), make_row("removed")],
        SCHEMA,
    )
    curr_df = iceberg_spark.createDataFrame(
        [
            make_row("same", _download_key="k2", _ingested_at=datetime(2026, 2, 1, 12)),
            make_row(
                "changed",
                individualcount=5,
                _download_key="k2",
                _ingested_at=datetime(2026, 2, 1, 12),
            ),
            make_row("added", _download_key="k2", _ingested_at=datetime(2026, 2, 1, 12)),
        ],
        SCHEMA,
    )
    to_upsert, to_delete = silver.compute_incremental_delta(prev_df, curr_df)
    upserts = {r["gbifid"]: r["_is_update"] for r in to_upsert.collect()}
    deletes = [r["gbifid"] for r in to_delete.collect()]

    assert upserts == {"changed": True, "added": False}
    assert deletes == ["removed"]


def test_build_silver_incremental_merge_into(iceberg_spark, monkeypatch):
    bronze_tbl = "lake.bronze.test_occ"
    silver_tbl = "lake.silver.test_occ"
    quar_tbl = "lake.silver.test_occ_quar"
    runs_tbl = "lake.ops.test_runs"

    monkeypatch.setattr(silver, "BRONZE_TABLE", bronze_tbl)
    monkeypatch.setattr(silver, "SILVER_TABLE", silver_tbl)
    monkeypatch.setattr(silver, "QUARANTINE_TABLE", quar_tbl)
    monkeypatch.setattr(audit, "RUNS_TABLE", runs_tbl)

    iceberg_spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    iceberg_spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")

    k1_rows = [
        make_row("unchanged", species="Species A"),
        make_row("to_update", species="Species B", individualcount=1),
        make_row("to_delete", species="Species C"),
        make_row(
            "to_degrade",
            species="Species D",
            decimallatitude=21.0285,
            decimallongitude=105.8542,
        ),
        make_row("to_fix", species="Species E", decimallatitude=None, decimallongitude=None),
    ]
    iceberg_spark.createDataFrame(k1_rows, SCHEMA).writeTo(bronze_tbl).using(
        "iceberg"
    ).createOrReplace()

    first = silver.build_silver(iceberg_spark, run_id="run-1")
    assert first["mode"] == "full"
    assert first["clean_rows"] == 4
    assert first["rejected_rows"] == 1

    k2_ts = datetime(2026, 2, 1, 12)
    k2_rows = [
        make_row("unchanged", species="Species A", _download_key="k2", _ingested_at=k2_ts),
        make_row(
            "to_update",
            species="Species B",
            individualcount=9,
            _download_key="k2",
            _ingested_at=k2_ts,
        ),
        make_row("new_clean", species="Species F", _download_key="k2", _ingested_at=k2_ts),
        # Coordinates corrected -> moves from quarantine to clean
        make_row(
            "to_fix",
            species="Species E",
            decimallatitude=11.94,
            decimallongitude=108.45,
            _download_key="k2",
            _ingested_at=k2_ts,
        ),
        # Coordinates degraded outside box -> moves from clean to quarantine
        make_row(
            "to_degrade",
            species="Species D",
            decimallatitude=13.8,
            decimallongitude=100.5,
            _download_key="k2",
            _ingested_at=k2_ts,
        ),
    ]
    iceberg_spark.createDataFrame(k2_rows, SCHEMA).writeTo(bronze_tbl).append()

    second = silver.build_silver(iceberg_spark, run_id="run-2")
    assert second["mode"] == "incremental"
    assert second["inserted_rows"] == 1
    assert second["updated_rows"] == 3
    assert second["deleted_rows"] == 1

    clean_map = {
        r["gbifid"]: r["individualcount"] for r in iceberg_spark.table(silver_tbl).collect()
    }
    quar_map = {
        r["gbifid"]: r["_reject_reason"] for r in iceberg_spark.table(quar_tbl).collect()
    }

    assert set(clean_map.keys()) == {"unchanged", "to_update", "new_clean", "to_fix"}
    assert clean_map["to_update"] == 9
    assert quar_map == {"to_degrade": "outside_vietnam_box"}

    runs = {r["run_id"]: r["mode"] for r in iceberg_spark.table(runs_tbl).collect()}
    assert runs == {"run-1": "full", "run-2": "incremental"}
