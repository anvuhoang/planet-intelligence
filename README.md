# Planet Intelligence

[![CI](https://github.com/anvuhoang/planet-intelligence/actions/workflows/ci.yml/badge.svg)](https://github.com/anvuhoang/planet-intelligence/actions/workflows/ci.yml)

A data lakehouse for open scientific data. The first domain is **wildlife**: species occurrence
records for Vietnam from [GBIF](https://www.gbif.org), enriched with conservation status from the
[IUCN Red List](https://www.iucnredlist.org), cleaned, indexed on a hexagonal H3 grid and served
through analytical marts and a dashboard. The next domain is climate.

## Why this project

Open scientific datasets live in separate institutions with incompatible schemas, spatial
resolutions and quality standards. Combining them usually means one-off scripts that cannot be
reused. This repository builds a medallion lakehouse where a new source only needs an ingestion
adapter and its own quality rules, while storage, table format and orchestration stay the same.

Questions the platform is built to answer:

1. How do observed species counts vary across regions and seasons in Vietnam?
2. Where are threatened species (IUCN `CR`, `EN`, `VU`) concentrated?
3. How do climate patterns relate to species observation seasonality? *(planned)*
4. How does data completeness and coordinate accuracy vary by contributing institution?

## Highlights

- **1,490,350 occurrence records** ingested through the GBIF Download API
- **Medallion architecture** on Apache Iceberg and MinIO (S3-compatible object storage)
- **No silent data loss:** every rejected or duplicate record is kept in a quarantine table with reason codes
- **Geospatial quality rules:** polygon border check against neighbouring countries, centroid detection, GBIF issue flags
- **H3 spatial index** (resolutions 5 and 7) on every clean record
- **IUCN Red List enrichment** with synonym resolution
- **dbt Gold layer** (star schema and marts) with data tests and generated documentation
- **Incremental `MERGE INTO` & audit log:** diffs consecutive GBIF snapshots, merges inserts/updates/deletes into Iceberg, and records run metrics in `lake.ops.pipeline_runs`
- **Orchestrated with Airflow**, with monthly schedules and dataset-aware triggers, fully containerised with CI on every push

## Architecture

```mermaid
flowchart LR
    GBIF[GBIF Download API] --> RAW[(Extracted archives)]
    IUCN[IUCN Red List DwC-A] --> RAW
    RAW --> BZ[(Bronze<br/>Iceberg)]
    BZ --> SV[(Silver<br/>Iceberg)]
    BZ --> QR[(Quarantine<br/>Iceberg)]
    SV --> GD[(Gold<br/>dbt + DuckDB)]
    QR --> GD
    GD --> DS[Dashboard<br/>Streamlit]
    AF{{Apache Airflow}} -.orchestrates.-> BZ
    AF -.orchestrates.-> SV
    AF -.orchestrates.-> GD
```

| Layer | Tables | Content |
|---|---|---|
| Bronze | `bronze.gbif_occurrence`, `bronze.iucn_redlist` | Source records with ingestion lineage columns |
| Silver | `silver.occurrence`, `silver.iucn_redlist` | Normalised taxonomy, recovered dates, H3 cells, IUCN lookup keyed by accepted and synonym names |
| Quarantine | `silver.occurrence_quarantine` | Rejected and duplicate records with `_reject_reason` |
| Gold | `fact_observation`, `dim_*`, `mart_*` | Star schema plus H3, threatened species, regional and data quality marts |

See [docs/architecture.md](docs/architecture.md) for pipelines, quality rules and design decisions.

## Results

Measured on the Vietnam GBIF export (`1,490,350` records) and the global IUCN Red List archive
(`310,544` raw rows → `293,258` accepted + synonym lookups):

| Stage | Outcome | Runtime |
|---|---|---:|
| `iucn_redlist` | `310,544` Bronze rows, `293,258` Silver lookup rows | 22.8 s |
| `silver_occurrence` | `1,090,156` clean rows (73.1%), `400,194` quarantined (26.9%), `1,916` H3 res-5 cells | 139.8 s |
| `gold_dbt` (`dbt run`) | 13 models (`3` staging views, `10` Gold tables) | 4.4 s |
| `gold_dbt` (`dbt test`) | `57` data tests passed (`0` errors) | 5.4 s |

| Gold Metric | Value |
|---|---|
| Clean observations | `1,090,156` |
| Distinct canonical species / families | `26,034` / `3,725` |
| IUCN threatened species observed in Vietnam | `910` (`148` CR, `358` EN, `404` VU across `13,549` observations) |

| Quarantine Reason | Rows |
|---|---:|
| `missing_coordinates` | 310,137 |
| `duplicate_observation` | 51,151 |
| `high_uncertainty` | 27,517 |
| `country_mismatch` | 8,142 |
| `outside_vietnam_border` | 4,740 |
| `invalid_coordinate_flag` | 4,550 |
| `outside_vietnam_box` | 3,632 |
| `country_or_grid_centroid` | 3,138 |
| `invalid_year` | 3 |

## Data quality rules

Rows failing any rule go to `silver.occurrence_quarantine`. A row can carry several reasons.

| Reason | Rule |
|---|---|
| `missing_coordinates` | Latitude or longitude is null |
| `outside_vietnam_box` | Outside the coarse bounding box (6–24°N, 102–118°E) |
| `outside_vietnam_border` | Inside a neighbouring country's land polygon (Natural Earth 1:50m) |
| `country_mismatch` | GBIF flag `COUNTRY_COORDINATE_MISMATCH` |
| `invalid_coordinate_flag` | GBIF flags such as `ZERO_COORDINATE` or `PRESUMED_SWAPPED_COORDINATE` |
| `country_or_grid_centroid` | Known gazetteer centroid or unverified integer-degree grid point |
| `high_uncertainty` | Coordinate uncertainty above 10 km |
| `invalid_year` | Before 1700 or after the ingestion year |
| `duplicate_observation` | Same species, coordinates, date and observer as a more precise record |

Records without a species name are kept, because they still count at genus and family level.

## Tech stack

| Area | Technology |
|---|---|
| Orchestration | Apache Airflow 2.10 (LocalExecutor, PostgreSQL) |
| Processing | PySpark 3.5 (local mode), pandas UDFs |
| Table format | Apache Iceberg 1.6 (Hadoop catalog) |
| Storage | MinIO |
| Transform | dbt with the DuckDB adapter |
| Spatial index | H3 |
| Dashboard | Streamlit, Plotly |
| Quality | pytest, ruff, dbt tests |
| Runtime | Docker Compose, Python 3.11 |

## Getting started

### Prerequisites

- Docker Desktop with about 8 GB of RAM available
- Several GB of free disk space for images, build cache and data
- A free [gbif.org](https://www.gbif.org) account

### Setup

```bash
cp .env.example .env    # then set GBIF_USER and GBIF_PASSWORD
docker compose up -d --build
```

| Service | URL | Default login |
|---|---|---|
| Airflow | http://localhost:8088 | `airflow` / `airflow` |
| JupyterLab | http://localhost:8888 | token `lakehouse` |
| MinIO (S3 API only) | http://localhost:9000 | `minioadmin` / `minioadmin` |

These are local development credentials. Do not use them on a shared or public host.
If port 8088 is taken, set `AIRFLOW_PORT` in `.env`.

### Run the pipeline

Trigger the DAGs in Airflow in this order:

| DAG | Tasks |
|---|---|
| `bronze_gbif` | `request_download` → `wait_for_download` → `fetch` → `load_bronze` |
| `iucn_redlist` | `fetch_archive` → `load_tables` |
| `climate_earth` | `fetch_climate` → `load_climate_bronze` → `build_climate_silver` |
| `silver_occurrence` | `build_silver` |
| `gold_dbt` | `dbt_run` → `dbt_test` → `dbt_docs` |
| `maintenance_iceberg` | `run_maintenance` (compaction, sorting, manifest rewrite, snapshot expiry) |

GBIF prepares the archive before it can be downloaded (about 17 minutes in the measured run).
The first Spark run also downloads the Iceberg and S3 libraries.

### Open the dashboard

```bash
docker compose cp airflow-scheduler:/opt/airflow/data/gold.duckdb ./data/gold.duckdb
pip install -e ".[dashboard]"
streamlit run dashboard/app.py
```

### Query the data

```python
from biodiversity_lakehouse.spark import build_spark

spark = build_spark("explore")
spark.sql("""
    SELECT family, COUNT(DISTINCT canonical_species) AS species_count
    FROM lake.silver.occurrence
    GROUP BY family
    ORDER BY species_count DESC
    LIMIT 10
""").show()
```

## Configuration

| Variable | Default | Description |
|---|---|---|
| `GBIF_USER`, `GBIF_PASSWORD` | empty | GBIF account, required to request a download |
| `GBIF_COUNTRY` | `VN` | ISO country code, filtered on GBIF's side |
| `GBIF_DOWNLOAD_KEY` | empty | Reuse an existing download instead of requesting a new one |
| `IUCN_DWCA_URL` | GBIF-hosted archive | Source of the IUCN Red List Darwin Core Archive |
| `AIRFLOW_PORT` | `8088` | Host port for the Airflow UI |
| `SPARK_DRIVER_MEMORY`, `SPARK_CORES` | `4g`, `4` | Spark local mode resources |
| `WAREHOUSE_BUCKET` | `warehouse` | Bucket holding the Iceberg tables |

See [.env.example](.env.example) for the full list.

## Development

```bash
make test    # pytest inside the container
make lint    # ruff
make dbt-run && make dbt-test && make dbt-docs
```

On Windows, add `--ignore EXE002` to the ruff command: mounted files appear executable in the container.

## Project structure

```text
dags/                              Airflow DAGs (orchestration only)
src/biodiversity_lakehouse/
  config.py                        Settings loaded from .env
  spark.py                         SparkSession with Iceberg and S3A
  ingestion/                       GBIF and IUCN adapters, shared IngestionSource protocol
  silver/                          Cleaning rules, taxonomy, border check, H3 indexing
dbt/                               Staging, star schema, marts, tests and seeds
dashboard/                         Streamlit dashboard
tests/                             Unit, Spark and DAG import tests
docs/                              Architecture and operations guides
```

- [Architecture](docs/architecture.md): pipelines, data model, quality rules, design decisions
- [Operations](docs/operations.md): commands, reruns and troubleshooting
- [Benchmarks](docs/benchmarks.md): Iceberg compaction, incremental delta, and query latency measurements

## Engineering notes

- **Filter at the source.** Reading the public GBIF snapshot on AWS meant scanning almost all of it to
  find Vietnam: 44 minutes and 32.5 GB without writing a row. The Download API filters before transfer.
- **Expect empty files.** GBIF's Parquet output contains zero-byte shards that abort Spark's schema
  inference, so only non-empty files are read.
- **Do not trust the country label alone.** A bounding box misses mismatched records that GBIF's flag
  catches, and a flag misses points that fall in a neighbouring country, so box, flags and polygons are combined.
- **Keep offshore records.** Hoang Sa and Truong Sa fall outside every land polygon of the neighbours,
  so the border check keeps them while rejecting points on Laotian or Cambodian soil.

## Roadmap

- [x] Bronze ingestion from GBIF
- [x] Silver cleaning with quarantine, H3 indexing and border validation
- [x] IUCN Red List enrichment
- [x] Gold marts with dbt, data tests and generated docs
- [x] Dashboard with H3 map and threatened species view
- [x] CI with GitHub Actions
- [x] Incremental ingestion with Iceberg `MERGE INTO`, schema evolution, and run audit logging
- [x] Iceberg storage & compaction benchmarks ([docs/benchmarks.md](docs/benchmarks.md))
- [x] Climate data (Open-Meteo ERA5, `2015–2025`) joined on H3 cell and month

## Data attribution

Occurrence data comes from [GBIF.org](https://www.gbif.org). Records carry individual licences
(CC0, CC BY or CC BY-NC), kept in the `license` column. Check them and cite the download before
publishing results. Conservation categories come from the
[IUCN Red List](https://www.iucnredlist.org). Country boundaries come from
[Natural Earth](https://www.naturalearthdata.com) (public domain).
