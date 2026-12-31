# Planet Intelligence

A data lakehouse for open scientific data. The first domain is **wildlife**: species occurrence records
for Vietnam from [GBIF](https://www.gbif.org), ingested, cleaned and prepared for analysis with
Airflow, Spark and Apache Iceberg. The next domain is climate.

**Status:** Bronze, Silver, and Gold (dbt-duckdb) are implemented, with CI and a Streamlit dashboard.

## Highlights

- **1,490,350 occurrence records** ingested through the GBIF Download API
- **Medallion architecture** on Apache Iceberg and MinIO (S3-compatible)
- **No silent data loss:** every rejected row is kept in a quarantine table with its reasons
- **Orchestrated with Airflow**, with a reschedule-mode sensor for GBIF's asynchronous downloads
- **Fully containerised** with Docker Compose; unit tests for ingestion, cleaning rules and DAGs

## Architecture

```mermaid
flowchart LR
    GBIF[GBIF Download API] --> RAW[(Downloaded Parquet)]
    RAW --> BRONZE[(Bronze<br/>Iceberg)]
    BRONZE --> SILVER[(Silver<br/>Iceberg)]
    BRONZE --> QUAR[(Quarantine<br/>Iceberg)]
    SILVER --> GOLD[(Gold<br/>dbt + DuckDB)]
    QUAR --> GOLD
    GOLD --> DASH[Dashboard<br/>Streamlit]
    AIRFLOW{{Apache Airflow}} -.orchestrates.-> BRONZE
    AIRFLOW -.orchestrates.-> SILVER
    AIRFLOW -.orchestrates.-> GOLD
```

| Layer | Table | Content |
|---|---|---|
| Bronze | `lake.bronze.gbif_occurrence` | Source records (selected columns) plus `_download_key`, `_ingested_at`, `_source`; partitioned by download and country |
| Silver | `lake.silver.occurrence` | Deduplicated records that pass the quality rules, with `observed_date`, `h3_res5`, and `h3_res7` |
| Silver | `lake.silver.occurrence_quarantine` | Rejected records (and biological duplicates) with `_reject_reason` |
| Gold | `gold.fact_observation`, `dim_*`, `mart_*` | Star schema & H3/regional/quality marts built with dbt-duckdb (45 data tests) |

## Data quality

Results of the Silver build on the current dataset:

| | Rows | Share |
|---|---:|---:|
| Bronze input | 1,490,350 | 100.0% |
| Clean | 1,091,071 | 73.2% |
| Quarantined | 399,279 | 26.8% |

| Rejection reason | Rule | Rows |
|---|---|---:|
| `missing_coordinates` | Latitude or longitude is null | 310,137 |
| `duplicate_observation` | Secondary biological duplicate (same species, coordinates, date, observer) | 51,194 |
| `high_uncertainty` | Coordinate uncertainty above 10 km | 27,517 |
| `country_mismatch` | GBIF flag `COUNTRY_COORDINATE_MISMATCH` | 8,142 |
| `invalid_coordinate_flag` | GBIF suspicious coordinate flags (`ZERO_COORDINATE`, `PRESUMED_SWAPPED_COORDINATE`, etc.) | 4,550 |
| `outside_vietnam_box` | Outside latitude 6–24, longitude 102–118 | 3,632 |
| `country_or_grid_centroid` | Vietnam country centroid (16°10'N, 107°50'E) or unverified integer-degree intersection | 2,577 |
| `invalid_year` | Before 1700 or after the ingestion year | 3 |

A row can have several reasons, so the reasons add up to more than the quarantined total.

Records without a species name are kept, because they still count at family and genus level.

## Tech stack

| Area | Technology |
|---|---|
| Orchestration | Apache Airflow 2.10 (LocalExecutor, PostgreSQL) |
| Processing | PySpark 3.5 (local mode) |
| Table format | Apache Iceberg 1.6 (Hadoop catalog) |
| Storage | MinIO |
| Exploration | JupyterLab |
| Quality | pytest, ruff |
| Runtime | Docker Compose, Python 3.11 |

## Getting started

### Prerequisites

- Docker Desktop, with about 8 GB of RAM available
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
| MinIO (S3 API only, no web console) | http://localhost:9000 | `minioadmin` / `minioadmin` |

These are local development credentials. Do not use them on a shared or public host.

### Run the pipeline

1. In Airflow, trigger `bronze_gbif`. GBIF prepares the file before it can be downloaded
   (about 17 minutes in the measured run).
2. When it succeeds, trigger `silver_occurrence`.
3. When Silver succeeds, trigger `gold_dbt` to build the DuckDB Gold star schema and run dbt tests.

```text
bronze_gbif:        request_download → wait_for_download → fetch → load_bronze
silver_occurrence:  build_silver
gold_dbt:           dbt_run → dbt_test
```

The first Spark run also downloads the Iceberg and S3 libraries.

### Query the data

In JupyterLab:

```python
from biodiversity_lakehouse.spark import build_spark

spark = build_spark("explore")
spark.sql("""
    SELECT family, COUNT(DISTINCT species) AS species_count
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
| `AIRFLOW_PORT` | `8088` | Host port for the Airflow UI |
| `SPARK_DRIVER_MEMORY`, `SPARK_CORES` | `4g`, `4` | Spark local mode resources |
| `WAREHOUSE_BUCKET` | `warehouse` | Bucket holding the Iceberg tables |

See [.env.example](.env.example) for the full list.

## Development

```bash
docker compose exec airflow-scheduler pytest -q
docker compose exec airflow-scheduler ruff check src tests dags
```

On Windows, add `--ignore EXE002` to the ruff command: mounted files appear executable inside the container.

## Project structure

```text
dags/                          Airflow DAGs (orchestration only)
src/biodiversity_lakehouse/
  config.py                    Settings loaded from .env
  spark.py                     SparkSession with Iceberg and S3A
  ingestion/gbif_download.py   Request, poll, download and extract
  ingestion/gbif.py            Bronze load
  silver/occurrence.py         Cleaning rules and quarantine
tests/                         Unit tests and DAG import test
docs/                          Vision, roadmap, architecture, operations (in Vietnamese)
```

- [Architecture](docs/architecture.md): components, data model, quality rules, design decisions
- [Operations](docs/operations.md): commands, reruns and troubleshooting

## Engineering notes

- **Filter at the source.** Reading the public GBIF snapshot on AWS meant scanning almost all of it to
  find Vietnam: 44 minutes and 32.5 GB without writing a row. The Download API filters before transfer.
- **Expect empty files.** GBIF's Parquet output contains zero-byte shards that abort Spark's schema
  inference, so only non-empty files are read.
- **Do not trust the country label alone.** A bounding box misses 4,512 mismatched records that GBIF's
  flag catches, so both checks are applied.

## Roadmap

- [x] Bronze ingestion from GBIF
- [x] Silver cleaning with quarantine
- [x] CI with GitHub Actions
- [x] Gold marts with dbt (dbt-duckdb)
- [x] Dashboard (Streamlit + Plotly)
- [ ] Incremental ingestion
- [ ] Climate data and species seasonality analysis

Details: [docs/roadmap.md](docs/roadmap.md) and [docs/vision.md](docs/vision.md).

## Data attribution

Occurrence data comes from [GBIF.org](https://www.gbif.org). Records carry individual licences
(CC0, CC BY or CC BY-NC), kept in the `license` column. Check them and cite the download before
publishing results.
