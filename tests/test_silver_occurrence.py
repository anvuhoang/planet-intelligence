from datetime import date, datetime

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("h3")

import h3
from pyspark.sql import SparkSession

from biodiversity_lakehouse.silver import occurrence as silver

SCHEMA = (
    "gbifid string, kingdom string, family string, species string, scientificname string, "
    "taxonkey string, specieskey string, taxonrank string, "
    "decimallatitude double, decimallongitude double, "
    "coordinateuncertaintyinmeters double, eventdate string, year int, month int, day int, "
    "issue array<string>, recordedby array<string>, _download_key string, _ingested_at timestamp"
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
        "kingdom": "ANIMALIA",
        "family": "pycnonotidae",
        "species": "Pycnonotus jocosus",
        "scientificname": "Pycnonotus jocosus (Linnaeus, 1758)",
        "taxonkey": "2486534",
        "specieskey": "2486534",
        "taxonrank": "species",
        "decimallatitude": 11.5,
        "decimallongitude": 107.3,
        "coordinateuncertaintyinmeters": None,
        "eventdate": None,
        "year": 2020,
        "month": 5,
        "day": 17,
        "issue": [],
        "recordedby": ["Observer A"],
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
            # Vientiane (Laos) sits inside Vietnam's coarse bounding box [6..24, 102..118]
            row("vientiane_laos", decimallatitude=17.9757, decimallongitude=102.6331),
            row("mismatch", issue=["COUNTRY_COORDINATE_MISMATCH"]),
            row("bad_coord_flag", issue=["PRESUMED_SWAPPED_COORDINATE"]),
            row("vn_centroid", decimallatitude=16.16667, decimallongitude=107.83333),
            row("hanoi_centroid", decimallatitude=21.03333, decimallongitude=105.85),
            row("int_grid", decimallatitude=22.0, decimallongitude=105.0),
            row("vague", coordinateuncertaintyinmeters=50_000.0),
            row("future", year=2999),
        ],
    )
    assert result == {
        "ok": "",
        "no_coords": "missing_coordinates",
        "bangkok": "outside_vietnam_box",
        "vientiane_laos": "outside_vietnam_border",
        "mismatch": "country_mismatch",
        "bad_coord_flag": "invalid_coordinate_flag",
        "vn_centroid": "country_or_grid_centroid",
        "hanoi_centroid": "country_or_grid_centroid",
        "int_grid": "country_or_grid_centroid",
        "vague": "high_uncertainty",
        "future": "invalid_year",
    }


def test_marine_archipelagos_and_verified_grid_points_are_kept(spark):
    rows = [
        row(
            "verified_int",
            decimallatitude=21.0,
            decimallongitude=106.0,
            coordinateuncertaintyinmeters=250.0,
        ),
        row("truong_sa", decimallatitude=8.644, decimallongitude=111.920, recordedby=["Marine"]),
    ]
    assert reasons(spark, rows) == {"verified_int": "", "truong_sa": ""}


def test_taxonomy_normalization_and_synonym_detection(spark):
    rows = [
        row(
            "synonym_rec",
            species="Nomascus leucogenys",
            scientificname="Hylobates leucogenys Ogilby, 1840",
            taxonkey="2436470",
            specieskey="5219572",
            taxonrank="species",
            decimallatitude=19.1,
            decimallongitude=104.9,
        ),
        row(
            "fallback_from_sciname",
            species=None,
            scientificname="Panthera tigris corbetti Mazak, 1968",
            taxonkey="5219422",
            specieskey="5219416",
            taxonrank="subspecies",
            decimallatitude=15.5,
            decimallongitude=107.5,
        ),
    ]
    clean, _ = silver.split_clean_rejected(spark.createDataFrame(rows, SCHEMA))
    by_id = {r["gbifid"]: r for r in clean.collect()}

    assert by_id["synonym_rec"]["kingdom"] == "Animalia"
    assert by_id["synonym_rec"]["family"] == "Pycnonotidae"
    assert by_id["synonym_rec"]["taxonrank"] == "SPECIES"
    assert by_id["synonym_rec"]["canonical_species"] == "Nomascus leucogenys"
    assert by_id["synonym_rec"]["is_synonym_or_infraspecific"] is True

    assert by_id["fallback_from_sciname"]["taxonrank"] == "SUBSPECIES"
    assert by_id["fallback_from_sciname"]["canonical_species"] == "Panthera tigris"
    assert by_id["fallback_from_sciname"]["is_synonym_or_infraspecific"] is True


def test_missing_optional_values_are_kept(spark):
    result = reasons(
        spark,
        [
            row("no_species", species=None, scientificname=None),
            row("no_year", year=None, month=None, day=None),
            row("no_issue", issue=None),
            row("no_recorder", recordedby=None),
        ],
    )
    assert set(result.values()) == {""}


def test_biological_duplicates_keep_most_precise_record_and_quarantine_rest(spark):
    result = reasons(
        spark,
        [
            row("dup_vague", coordinateuncertaintyinmeters=500.0),
            row("dup_precise", coordinateuncertaintyinmeters=25.0),
            row("no_recorder_1", recordedby=[]),
            row("no_recorder_2", recordedby=[]),
        ],
    )
    assert result == {
        "dup_precise": "",
        "dup_vague": "duplicate_observation",
        "no_recorder_1": "",
        "no_recorder_2": "",
    }


def test_row_can_have_several_reasons(spark):
    _, rejected = silver.split_clean_rejected(
        spark.createDataFrame(
            [row("x", decimallatitude=50.0, issue=["COUNTRY_COORDINATE_MISMATCH"])], SCHEMA
        )
    )
    assert silver.count_by_reason(rejected) == {"outside_vietnam_box": 1, "country_mismatch": 1}


def test_eventdate_fallback_without_fake_january_spikes(spark):
    clean, _ = silver.split_clean_rejected(
        spark.createDataFrame(
            [
                row("full"),
                row(
                    "iso_ts",
                    year=None,
                    month=None,
                    day=None,
                    eventdate="2021-08-14T09:30:00",
                ),
                row(
                    "short_survey",
                    year=2010,
                    month=4,
                    day=None,
                    eventdate="2010-04-22/2010-04-24",
                ),
                row(
                    "whole_month",
                    year=1887,
                    month=None,
                    day=None,
                    eventdate="1887-03-01/1887-03-31",
                ),
                row(
                    "whole_year",
                    year=None,
                    month=None,
                    day=None,
                    eventdate="1866-01-01/1866-12-31",
                ),
                row("ym_only", year=None, month=None, day=None, eventdate="1999-11"),
            ],
            SCHEMA,
        )
    )
    by_id = {
        r["gbifid"]: (r["year"], r["month"], r["day"], r["observed_date"])
        for r in clean.collect()
    }
    assert by_id == {
        "full": (2020, 5, 17, date(2020, 5, 17)),
        "iso_ts": (2021, 8, 14, date(2021, 8, 14)),
        "short_survey": (2010, 4, 22, date(2010, 4, 22)),
        "whole_month": (1887, 3, None, None),
        "whole_year": (1866, None, None, None),
        "ym_only": (1999, 11, None, None),
    }


def test_h3_cells_attached_to_clean_rows(spark):
    rows = [row("hanoi", decimallatitude=21.0285, decimallongitude=105.8542)]
    clean, _ = silver.split_clean_rejected(spark.createDataFrame(rows, SCHEMA))
    rec = clean.collect()[0]
    assert rec["h3_res5"] == h3.latlng_to_cell(21.0285, 105.8542, 5)
    assert rec["h3_res7"] == h3.latlng_to_cell(21.0285, 105.8542, 7)


def test_only_latest_download_and_no_duplicates(spark):
    newer = {"_download_key": "k2", "_ingested_at": datetime(2026, 2, 1, 12)}
    df = spark.createDataFrame(
        [row("old_only"), row("a"), row("a", **newer), row("a", **newer)], SCHEMA
    )
    result = silver.deduplicate(silver.latest_download(df)).collect()
    assert [(r["gbifid"], r["_download_key"]) for r in result] == [("a", "k2")]
