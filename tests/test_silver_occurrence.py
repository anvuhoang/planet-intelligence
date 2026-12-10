from datetime import date, datetime

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession

from biodiversity_lakehouse.silver import occurrence as silver

SCHEMA = (
    "gbifid string, species string, decimallatitude double, decimallongitude double, "
    "coordinateuncertaintyinmeters double, year int, month int, day int, "
    "issue array<string>, _download_key string, _ingested_at timestamp"
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("test-silver")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


def row(gbifid, **kw):
    base = {
        "gbifid": gbifid,
        "species": "Species a",
        "decimallatitude": 11.5,
        "decimallongitude": 107.3,
        "coordinateuncertaintyinmeters": None,
        "year": 2020,
        "month": 5,
        "day": 17,
        "issue": [],
        "_download_key": "k1",
        "_ingested_at": datetime(2026, 1, 1, 12),
    }
    return base | kw


def reasons(spark, rows):
    clean, rejected = silver.split_clean_rejected(spark.createDataFrame(rows, SCHEMA))
    result = {r["gbifid"]: "" for r in clean.collect()}
    result |= {r["gbifid"]: r["_reject_reason"] for r in rejected.collect()}
    return result


def test_each_rule_sends_row_to_quarantine(spark):
    result = reasons(
        spark,
        [
            row("ok"),
            row("no_coords", decimallatitude=None),
            row("bangkok", decimallatitude=13.8, decimallongitude=100.5),
            row("mismatch", issue=["COUNTRY_COORDINATE_MISMATCH"]),
            row("vague", coordinateuncertaintyinmeters=50_000.0),
            row("future", year=2999),
        ],
    )
    assert result == {
        "ok": "",
        "no_coords": "missing_coordinates",
        "bangkok": "outside_vietnam_box",
        "mismatch": "country_mismatch",
        "vague": "high_uncertainty",
        "future": "invalid_year",
    }


def test_missing_optional_values_are_kept(spark):
    result = reasons(
        spark,
        [
            row("no_species", species=None),
            row("no_year", year=None),
            row("no_issue", issue=None),
        ],
    )
    assert set(result.values()) == {""}


def test_row_can_have_several_reasons(spark):
    _, rejected = silver.split_clean_rejected(
        spark.createDataFrame(
            [row("x", decimallatitude=50.0, issue=["COUNTRY_COORDINATE_MISMATCH"])], SCHEMA
        )
    )
    assert silver.count_by_reason(rejected) == {"outside_vietnam_box": 1, "country_mismatch": 1}


def test_observed_date(spark):
    clean, _ = silver.split_clean_rejected(
        spark.createDataFrame([row("full"), row("partial", day=None)], SCHEMA)
    )
    dates = {r["gbifid"]: r["observed_date"] for r in clean.collect()}
    assert dates == {"full": date(2020, 5, 17), "partial": None}


def test_only_latest_download_and_no_duplicates(spark):
    newer = {"_download_key": "k2", "_ingested_at": datetime(2026, 2, 1, 12)}
    df = spark.createDataFrame(
        [row("old_only"), row("a"), row("a", **newer), row("a", **newer)], SCHEMA
    )
    result = silver.deduplicate(silver.latest_download(df)).collect()
    assert [(r["gbifid"], r["_download_key"]) for r in result] == [("a", "k2")]
