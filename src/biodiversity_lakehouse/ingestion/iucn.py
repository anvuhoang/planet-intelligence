"""IUCN Red List Darwin Core Archive ingestion (Bronze & Silver).

Downloads the official IUCN Red List checklist archive hosted on GBIF, loads raw global
assessments into `lake.bronze.iucn_redlist`, and builds a normalized lookup table
`lake.silver.iucn_redlist` covering both accepted binomials and taxonomic synonyms.
"""

from __future__ import annotations

import re
import zipfile
from pathlib import Path

import requests
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType, StructField, StructType

from ..config import Settings

IUCN_BRONZE_TABLE = "lake.bronze.iucn_redlist"
IUCN_SILVER_TABLE = "lake.silver.iucn_redlist"

STATUS_MAP: dict[str, tuple[str, str, int]] = {
    "extinct": ("EX", "Extinct", 8),
    "extinct in the wild": ("EW", "Extinct in the Wild", 7),
    "critically endangered": ("CR", "Critically Endangered", 6),
    "endangered": ("EN", "Endangered", 5),
    "vulnerable": ("VU", "Vulnerable", 4),
    "near threatened": ("NT", "Near Threatened", 3),
    "conservation dependent": ("NT", "Near Threatened", 3),
    "least concern": ("LC", "Least Concern", 2),
    "data deficient": ("DD", "Data Deficient", 1),
}

THREATENED_CODES = {"CR", "EN", "VU"}
_BINOMIAL_RE = re.compile(r"^([A-Z][a-z-]+)\s+([a-z-]+)")

BRONZE_SCHEMA = StructType(
    [
        StructField("taxon_id", StringType(), nullable=False),
        StructField("accepted_taxon_id", StringType(), nullable=False),
        StructField("scientific_name", StringType(), nullable=False),
        StructField("kingdom", StringType(), nullable=True),
        StructField("family", StringType(), nullable=True),
        StructField("genus", StringType(), nullable=True),
        StructField("specific_epithet", StringType(), nullable=True),
        StructField("taxon_rank", StringType(), nullable=True),
        StructField("taxonomic_status", StringType(), nullable=True),
        StructField("locality", StringType(), nullable=True),
        StructField("threat_status_raw", StringType(), nullable=False),
    ]
)

SILVER_SCHEMA = StructType(
    [
        StructField("lookup_species", StringType(), nullable=False),
        StructField("accepted_species", StringType(), nullable=False),
        StructField("taxonomic_status", StringType(), nullable=False),
        StructField("iucn_taxon_id", StringType(), nullable=False),
        StructField("iucn_code", StringType(), nullable=False),
        StructField("iucn_category", StringType(), nullable=False),
        StructField("is_threatened", BooleanType(), nullable=False),
    ]
)


def extract_binomial(name: str | None) -> str | None:
    if not name:
        return None
    m = _BINOMIAL_RE.match(name.strip())
    if not m:
        return None
    return f"{m.group(1)} {m.group(2)}"


def fetch_iucn_archive(
    settings: Settings,
    session: requests.Session | None = None,
) -> Path:
    """Download and extract the IUCN Red List DwC-A archive idempotently."""
    target = Path(settings.iucn_data_dir)
    done_marker = target / "_SUCCESS"
    if done_marker.exists() and (target / "taxon.txt").exists():
        return target

    target.mkdir(parents=True, exist_ok=True)
    zip_path = target / "iucn-latest.zip"
    if not zip_path.exists():
        s = session or requests.Session()
        with s.get(settings.iucn_dwca_url, stream=True, timeout=120) as resp:
            resp.raise_for_status()
            with open(zip_path, "wb") as f:
                f.writelines(resp.iter_content(chunk_size=1024 * 1024))

    with zipfile.ZipFile(zip_path) as zf:
        zf.extractall(target)
    zip_path.unlink(missing_ok=True)
    done_marker.touch()
    return target


def parse_iucn_files(data_dir: Path) -> tuple[list[tuple], list[tuple]]:
    """Parse `taxon.txt` and `distribution.txt` into raw Bronze rows and clean Silver rows."""
    dist_by_id: dict[str, tuple[str, str]] = {}
    with open(data_dir / "distribution.txt", encoding="utf-8", errors="replace") as f:
        for line in f:
            parts = line.rstrip("\r\n").split("\t")
            if len(parts) <= 5:
                continue
            tid = parts[0].strip()
            locality = parts[2].strip()
            raw_status = parts[5].strip()
            if not tid or not raw_status:
                continue
            if locality == "Global" or tid not in dist_by_id:
                dist_by_id[tid] = (locality, raw_status)

    accepted_names: dict[str, str] = {}
    raw_taxa: list[list[str]] = []
    with open(data_dir / "taxon.txt", encoding="utf-8", errors="replace") as f:
        for line in f:
            parts = line.rstrip("\r\n").split("\t")
            if len(parts) < 14:
                continue
            raw_taxa.append(parts)
            tid = parts[0].strip()
            status = parts[12].strip().lower()
            genus = parts[7].strip()
            epithet = parts[8].strip()
            binom = (
                f"{genus.capitalize()} {epithet.lower()}"
                if genus and epithet
                else extract_binomial(parts[1])
            )
            if status == "accepted" and binom:
                accepted_names[tid] = binom

    bronze_rows: list[tuple] = []
    # Map lookup_species -> (is_accepted_rank, severity_rank, silver_tuple)
    best_silver: dict[str, tuple[int, int, tuple]] = {}

    for parts in raw_taxa:
        tid = parts[0].strip()
        sci_name = parts[1].strip()
        kingdom = parts[2].strip() or None
        family = parts[6].strip() or None
        genus = parts[7].strip() or None
        epithet = parts[8].strip() or None
        rank = parts[10].strip().lower() or None
        tax_status = parts[12].strip().lower() or "accepted"
        acc_id = parts[13].strip() or tid

        dist = dist_by_id.get(acc_id) or dist_by_id.get(tid)
        if not dist:
            continue
        locality, raw_status = dist
        bronze_rows.append(
            (
                tid,
                acc_id,
                sci_name,
                kingdom,
                family,
                genus,
                epithet,
                rank,
                tax_status,
                locality,
                raw_status,
            )
        )

        mapped = STATUS_MAP.get(raw_status.lower())
        if not mapped:
            continue
        code, category, severity = mapped

        lookup = (
            f"{genus.capitalize()} {epithet.lower()}"
            if tax_status == "accepted" and genus and epithet
            else extract_binomial(sci_name)
        )
        if not lookup:
            continue
        accepted_species = accepted_names.get(acc_id, lookup)
        is_acc_priority = 1 if tax_status == "accepted" else 0
        candidate_key = (is_acc_priority, severity)

        prev = best_silver.get(lookup)
        if prev is None or candidate_key > (prev[0], prev[1]):
            best_silver[lookup] = (
                is_acc_priority,
                severity,
                (
                    lookup,
                    accepted_species,
                    tax_status,
                    acc_id,
                    code,
                    category,
                    code in THREATENED_CODES,
                ),
            )

    silver_rows = [entry[2] for entry in best_silver.values()]
    return bronze_rows, silver_rows


def build_iucn_tables(spark: SparkSession, data_dir: Path) -> dict[str, int]:
    """Write `lake.bronze.iucn_redlist` and `lake.silver.iucn_redlist` Iceberg tables."""
    bronze_rows, silver_rows = parse_iucn_files(data_dir)

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")

    bronze_df = (
        spark.createDataFrame(bronze_rows, schema=BRONZE_SCHEMA)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source", F.lit("gbif-iucn-dwca"))
    )
    bronze_df.writeTo(IUCN_BRONZE_TABLE).using("iceberg").createOrReplace()

    silver_df = spark.createDataFrame(silver_rows, schema=SILVER_SCHEMA).withColumn(
        "_ingested_at", F.current_timestamp()
    )
    silver_df.writeTo(IUCN_SILVER_TABLE).using("iceberg").createOrReplace()

    return {
        "bronze_rows": spark.table(IUCN_BRONZE_TABLE).count(),
        "silver_rows": spark.table(IUCN_SILVER_TABLE).count(),
    }


class IucnIngestionSource:
    """IngestionSource adapter for the IUCN Red List Darwin Core Archive."""

    name = "iucn"
    bronze_table = IUCN_BRONZE_TABLE

    def fetch(self, settings: Settings) -> Path:
        return fetch_iucn_archive(settings)

    def load_bronze(self, spark: SparkSession, data_path: Path) -> int:
        stats = build_iucn_tables(spark, data_path)
        return stats["bronze_rows"]
