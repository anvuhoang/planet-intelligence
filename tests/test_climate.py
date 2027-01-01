from datetime import date, datetime
from unittest.mock import MagicMock

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession

from biodiversity_lakehouse.config import Settings
from biodiversity_lakehouse.ingestion import climate as climate_ing
from biodiversity_lakehouse.ingestion.base import IngestionSource
from biodiversity_lakehouse.silver import climate as climate_silver


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("test-climate")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_climate_source_satisfies_ingestion_protocol():
    assert isinstance(climate_ing.ClimateIngestionSource(), IngestionSource)


def test_fetch_climate_batches_checkpoints_and_resumes(tmp_path):
    settings = Settings(
        climate_data_dir=str(tmp_path / "climate"),
        climate_batch_size=1,
        climate_poll_delay_seconds=0,
        climate_start_date="2024-01-01",
        climate_end_date="2024-01-02",
    )
    cells = [
        ("85411cb7fffffff", 21.0285, 105.8542),
        ("8565b6affffffff", 11.9404, 108.4583),
    ]

    # Pre-seed batch 0 as already completed to verify checkpoint resume
    out_dir = tmp_path / "climate"
    out_dir.mkdir(parents=True)
    (out_dir / "batch_0000.json.gz").write_bytes(b"cached")
    (out_dir / "batch_0000.done").touch()

    session = MagicMock()
    resp = session.get.return_value
    resp.status_code = 200
    resp.json.return_value = {
        "daily": {
            "time": ["2024-01-01", "2024-01-02"],
            "temperature_2m_mean": [18.5, 19.5],
            "precipitation_sum": [0.0, 2.5],
        }
    }

    result_dir = climate_ing.fetch_climate_batches(
        cells, settings, session=session, sleep=lambda _: None
    )
    assert (result_dir / "_SUCCESS").exists()
    assert session.get.call_count == 1

    rows = climate_ing.parse_batch_file(result_dir / "batch_0001.json.gz")
    assert len(rows) == 2
    assert rows[0][0] == "8565b6affffffff"
    assert rows[0][3] == date(2024, 1, 1)
    assert rows[1][4:] == (19.5, 2.5)


def test_climate_silver_quality_rules_and_monthly_aggregation(spark):
    ts = datetime(2026, 1, 1, 12)
    rows = [
        ("85411cb7fffffff", 21.0, 105.8, date(2024, 5, 1), 26.0, 0.0, ts, "open-meteo-era5"),
        ("85411cb7fffffff", 21.0, 105.8, date(2024, 5, 2), 28.0, 4.0, ts, "open-meteo-era5"),
        # Null weather value -> quarantined
        ("85411cb7fffffff", 21.0, 105.8, date(2024, 5, 3), None, 1.0, ts, "open-meteo-era5"),
        # Implausible temperature -> quarantined
        ("85411cb7fffffff", 21.0, 105.8, date(2024, 5, 4), 75.0, 0.0, ts, "open-meteo-era5"),
        # Negative precipitation -> quarantined
        ("85411cb7fffffff", 21.0, 105.8, date(2024, 5, 5), 25.0, -2.0, ts, "open-meteo-era5"),
    ]
    schema = (
        "h3_res5 string, latitude double, longitude double, observed_date date, "
        "temp_mean_c double, precip_sum_mm double, _ingested_at timestamp, _source string"
    )
    monthly, rejected = climate_silver.split_and_aggregate(spark.createDataFrame(rows, schema))

    m_rows = monthly.collect()
    assert len(m_rows) == 1
    assert m_rows[0]["avg_temp_c"] == 27.0
    assert m_rows[0]["min_temp_c"] == 26.0
    assert m_rows[0]["max_temp_c"] == 28.0
    assert m_rows[0]["total_precip_mm"] == 4.0
    assert m_rows[0]["rainy_days"] == 1
    assert m_rows[0]["valid_days"] == 2

    reasons = {r["observed_date"]: r["_reject_reason"] for r in rejected.collect()}
    assert reasons == {
        date(2024, 5, 3): "missing_weather_values",
        date(2024, 5, 4): "invalid_temperature",
        date(2024, 5, 5): "negative_precipitation",
    }
