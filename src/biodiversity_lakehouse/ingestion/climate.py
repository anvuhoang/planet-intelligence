"""Open-Meteo ERA5 historical climate ingestion (Bronze Iceberg).

Extracts distinct H3 resolution-5 cell centroids from Silver wildlife occurrences,
fetches daily temperature and precipitation in checkpointed batches, and writes raw
daily series into `lake.bronze.climate_daily`.
"""

from __future__ import annotations

import gzip
import json
import logging
import time
import uuid
from datetime import date
from pathlib import Path

import h3
import requests
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DoubleType, StringType, StructField, StructType

from ..config import Settings
from ..ops.audit import record_run
from ..silver.occurrence import SILVER_TABLE

logger = logging.getLogger(__name__)

CLIMATE_BRONZE_TABLE = "lake.bronze.climate_daily"
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
MAX_RETRIES = 4

CLIMATE_BRONZE_SCHEMA = StructType(
    [
        StructField("h3_res5", StringType(), nullable=False),
        StructField("latitude", DoubleType(), nullable=False),
        StructField("longitude", DoubleType(), nullable=False),
        StructField("observed_date", DateType(), nullable=False),
        StructField("temp_mean_c", DoubleType(), nullable=True),
        StructField("precip_sum_mm", DoubleType(), nullable=True),
    ]
)


def extract_h3_centers(
    spark: SparkSession,
    silver_table: str = SILVER_TABLE,
) -> list[tuple[str, float, float]]:
    """Return sorted `(h3_res5, lat, lon)` tuples for all distinct H3 cells in Silver."""
    rows = (
        spark.table(silver_table)
        .where(F.col("h3_res5").isNotNull())
        .select("h3_res5")
        .distinct()
        .orderBy("h3_res5")
        .collect()
    )
    centers: list[tuple[str, float, float]] = []
    for r in rows:
        cell = r["h3_res5"]
        lat, lon = h3.cell_to_latlng(cell)
        centers.append((cell, round(lat, 5), round(lon, 5)))
    return centers


def _fetch_batch_with_retry(
    session: requests.Session,
    url: str,
    params: dict[str, str],
    sleep=time.sleep,
) -> list[dict]:
    for attempt in range(MAX_RETRIES + 1):
        resp = session.get(url, params=params, timeout=60)
        if resp.status_code == 200:
            payload = resp.json()
            return payload if isinstance(payload, list) else [payload]
        if resp.status_code in RETRYABLE_STATUS_CODES and attempt < MAX_RETRIES:
            wait_sec = 2.0 * (2**attempt)
            logger.warning(
                "Open-Meteo HTTP %s; retrying in %.1fs (attempt %d/%d)",
                resp.status_code,
                wait_sec,
                attempt + 1,
                MAX_RETRIES,
            )
            sleep(wait_sec)
            continue
        resp.raise_for_status()
    return []


def fetch_climate_batches(
    cells: list[tuple[str, float, float]],
    settings: Settings,
    *,
    session: requests.Session | None = None,
    sleep=time.sleep,
) -> Path:
    """Fetch daily ERA5 weather for `cells` with per-batch checkpoints for resumability."""
    target = Path(settings.climate_data_dir)
    done_marker = target / "_SUCCESS"
    if done_marker.exists():
        return target

    target.mkdir(parents=True, exist_ok=True)
    if not cells:
        done_marker.touch()
        return target

    s = session or requests.Session()
    batch_size = max(1, settings.climate_batch_size)
    total_batches = (len(cells) + batch_size - 1) // batch_size

    for batch_idx in range(total_batches):
        batch_done = target / f"batch_{batch_idx:04d}.done"
        batch_file = target / f"batch_{batch_idx:04d}.json.gz"
        if batch_done.exists() and batch_file.exists():
            continue

        chunk = cells[batch_idx * batch_size : (batch_idx + 1) * batch_size]
        params = {
            "latitude": ",".join(str(lat) for _, lat, _ in chunk),
            "longitude": ",".join(str(lon) for _, _, lon in chunk),
            "start_date": settings.climate_start_date,
            "end_date": settings.climate_end_date,
            "daily": "temperature_2m_mean,precipitation_sum",
            "timezone": "UTC",
        }
        responses = _fetch_batch_with_retry(s, settings.climate_api_url, params, sleep=sleep)
        if len(responses) != len(chunk):
            raise RuntimeError(
                f"Batch {batch_idx}: expected {len(chunk)} locations, got {len(responses)}"
            )

        records = [
            {
                "h3_res5": cell,
                "latitude": lat,
                "longitude": lon,
                "daily": loc_payload.get("daily", {}),
            }
            for (cell, lat, lon), loc_payload in zip(chunk, responses, strict=True)
        ]
        with gzip.open(batch_file, "wt", encoding="utf-8") as gz:
            json.dump(records, gz)
        batch_done.touch()

        if batch_idx + 1 < total_batches and settings.climate_poll_delay_seconds > 0:
            sleep(settings.climate_poll_delay_seconds)

    done_marker.touch()
    return target


def parse_batch_file(path: Path) -> list[tuple]:
    """Parse one gzipped batch JSON into flat daily tuples matching `CLIMATE_BRONZE_SCHEMA`."""
    with gzip.open(path, "rt", encoding="utf-8") as gz:
        entries = json.load(gz)

    rows: list[tuple] = []
    for entry in entries:
        cell = entry["h3_res5"]
        lat = float(entry["latitude"])
        lon = float(entry["longitude"])
        daily = entry.get("daily", {})
        dates = daily.get("time") or []
        temps = daily.get("temperature_2m_mean") or []
        precips = daily.get("precipitation_sum") or []

        for d_str, temp, precip in zip(dates, temps, precips, strict=False):
            rows.append(
                (
                    cell,
                    lat,
                    lon,
                    date.fromisoformat(d_str),
                    float(temp) if temp is not None else None,
                    float(precip) if precip is not None else None,
                )
            )
    return rows


def write_climate_bronze(
    spark: SparkSession,
    data_dir: Path,
    *,
    run_id: str | None = None,
) -> int:
    """Load extracted Open-Meteo batches into `lake.bronze.climate_daily`."""
    t0 = time.perf_counter()
    batch_files = sorted(data_dir.glob("batch_*.json.gz"))
    if not batch_files:
        raise FileNotFoundError(f"No climate batch files found in {data_dir}")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    chunk_size = 5
    for idx in range(0, len(batch_files), chunk_size):
        chunk_rows: list[tuple] = []
        for bf in batch_files[idx : idx + chunk_size]:
            chunk_rows.extend(parse_batch_file(bf))
        if not chunk_rows:
            continue
        df = (
            spark.createDataFrame(chunk_rows, schema=CLIMATE_BRONZE_SCHEMA)
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source", F.lit("open-meteo-era5"))
        )
        if idx == 0:
            (
                df.writeTo(CLIMATE_BRONZE_TABLE)
                .using("iceberg")
                .partitionedBy(F.years("observed_date"))
                .createOrReplace()
            )
        else:
            df.writeTo(CLIMATE_BRONZE_TABLE).append()
    row_count = spark.table(CLIMATE_BRONZE_TABLE).count()
    record_run(
        spark,
        run_id=run_id or f"climate-bronze-{uuid.uuid4().hex[:12]}",
        pipeline_name="climate_bronze",
        mode="full",
        input_rows=row_count,
        inserted_rows=row_count,
        duration_seconds=time.perf_counter() - t0,
    )
    return row_count


class ClimateIngestionSource:
    """IngestionSource adapter for Open-Meteo ERA5 climate data."""

    name = "climate"
    bronze_table = CLIMATE_BRONZE_TABLE

    def __init__(self, spark: SparkSession | None = None) -> None:
        self._spark = spark

    def fetch(self, settings: Settings) -> Path:
        if self._spark is None:
            raise RuntimeError("ClimateIngestionSource requires a SparkSession to read H3 cells.")
        cells = extract_h3_centers(self._spark)
        return fetch_climate_batches(cells, settings)

    def load_bronze(self, spark: SparkSession, data_path: Path) -> int:
        return write_climate_bronze(spark, data_path)
