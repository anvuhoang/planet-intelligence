# System Architecture

This document describes the **running system**. Planned extensions are explicitly labeled.
Related documents: [README](../README.md) · [operations.md](operations.md)

## 1. End-to-End Data Flow

```mermaid
flowchart LR
    GBIF[GBIF Download API] -->|Parquet zip| VOL[(Docker Volume<br/>gbif-data)]
    IUCN[IUCN Red List DwC-A] -->|TSV zip| VOL
    VOL -->|PySpark| BZG[(bronze.gbif_occurrence)]
    VOL -->|PySpark| BZI[(bronze.iucn_redlist)]
    BZG -->|PySpark + H3 + Polygons| SVG[(silver.occurrence)]
    BZG -->|PySpark| QRG[(silver.occurrence_quarantine)]
    BZI -->|PySpark| SVI[(silver.iucn_redlist)]
    SVG -->|dbt-duckdb| GLD[(Gold Star Schema & Marts)]
    QRG -->|dbt-duckdb| GLD
    SVI -->|dbt-duckdb| GLD
    GLD --> DSH[Streamlit + Plotly Dashboard]
```

Bronze and Silver tables are stored in Apache Iceberg format inside MinIO (`warehouse` bucket).
Gold marts are materialized by `dbt-duckdb` directly from the Silver Iceberg tables over S3.

## 2. Runtime Components

| Docker Compose Service | Role |
|---|---|
| `airflow-webserver` | Airflow web UI exposed on `AIRFLOW_PORT` (default `8088`) |
| `airflow-scheduler` | Schedules tasks and executes local PySpark and `dbt` jobs |
| `airflow-init` | One-shot database migration and admin account bootstrap |
| `postgres` | Airflow metadata database (stores orchestration state, not scientific data) |
| `minio` | S3-compatible object storage hosting the Apache Iceberg warehouse |
| `jupyter` | Local-only JupyterLab (`127.0.0.1:8888`) for interactive Spark SQL exploration |

| Named Volume | Contents | Recovery if Lost |
|---|---|---|
| `minio-data` | Bronze and Silver Iceberg tables | Rerun `bronze_gbif`, `iucn_redlist`, and `silver_occurrence` |
| `gbif-data` | Extracted GBIF & IUCN archives plus `gold.duckdb` | Re-downloaded automatically on next DAG run |
| `postgres-data` | Airflow DAG run history | Run history resets |
| `spark-ivy` | Cached Maven JARs for Iceberg and Hadoop AWS | Re-downloaded automatically by Spark |
| `airflow-logs` | Airflow task execution logs | Historical task logs lost |

## 3. Repository Layout

```text
dags/                          Thin Airflow DAGs (wiring only, no business logic)
src/biodiversity_lakehouse/
  config.py                    Typed environment settings (pydantic-settings)
  spark.py                     build_spark(): SparkSession + Iceberg + S3A
  ingestion/
    base.py                    Shared IngestionSource protocol across sources
    gbif_download.py           GBIF Download API client, polling, and archive extraction
    gbif.py                    GBIF Bronze Iceberg writer with schema evolution
    iucn.py                    IUCN Red List DwC-A parser and Bronze/Silver writer
  ops/
    audit.py                   Pipeline run audit logging (`lake.ops.pipeline_runs`)
  silver/
    boundaries.py              Vectorized Natural Earth polygon border validation
    data/boundaries.json       Bundled 1:50m Vietnam & neighboring land polygons
    occurrence.py              Taxonomy normalization, date recovery, quality rules, H3 indexing
dbt/                           dbt-duckdb project (staging views, star schema, analytical marts, tests)
dashboard/app.py               Streamlit + Plotly interactive H3 & conservation dashboard
tests/                         Unit, PySpark, and DAG import tests
```

All transformation logic lives under `src/` and `dbt/` so it can be unit-tested without starting
Airflow. DAG files perform lazy imports inside tasks so scheduler parsing stays lightweight.

## 4. Orchestration Pipelines (Airflow)

### `bronze_gbif`
`request_download -> wait_for_download -> fetch -> load_bronze`
- Submits a server-side `COUNTRY = VN` filter in `SIMPLE_PARQUET` format (or reuses `GBIF_DOWNLOAD_KEY`).
- Uses a `reschedule`-mode sensor polling every 60 seconds so worker slots are never blocked while GBIF prepares the archive.
- Filters out 0-byte Parquet shards before reading and writes idempotently to `lake.bronze.gbif_occurrence` partitioned by `(_download_key, countrycode)`.

### `iucn_redlist`
`fetch_archive -> load_tables`
- Downloads the official IUCN Red List Darwin Core Archive hosted on GBIF (`iucn-latest.zip`).
- Loads raw global assessments into `lake.bronze.iucn_redlist` and builds a deduplicated binomial lookup table `lake.silver.iucn_redlist` covering both accepted names and taxonomic synonyms (`acceptedNameUsageID`).

### `silver_occurrence`
`build_silver`
1. Checks whether at least two GBIF snapshots exist in Bronze; if so, computes a SHA-256 content diff (`compute_incremental_delta`) and applies Iceberg `MERGE INTO` for inserts, updates, deletes, and clean/quarantine transitions (pass `{"force_full": true}` in DAG config to force a full rebuild).
2. Standardizes taxonomic ranks, title-cases higher taxa, derives `canonical_species`, and flags synonyms/infraspecific records (`is_synonym_or_infraspecific`).
3. Recovers missing temporal fields (`observed_date`, `year`, `month`, `day`) from ISO `eventdate` strings while avoiding artificial January-1 spikes on whole-year/whole-month intervals.
4. Evaluates spatial polygon boundaries, centroid checks, GBIF issue flags, uncertainty thresholds, and biological duplicate detection.
5. Attaches H3 hexagonal indices (`h3_res5` ~253 km², `h3_res7` ~5.16 km²) to clean records, routes rejected rows to `lake.silver.occurrence_quarantine`, and logs execution metrics to `lake.ops.pipeline_runs`.

### `gold_dbt`
`dbt_run -> dbt_test -> dbt_docs`
- Reads Silver Iceberg tables directly from MinIO via DuckDB's `iceberg` and `httpfs` extensions.
- Materializes the Gold star schema (`fact_observation`, `dim_species`, `dim_location`, `dim_time`, `dim_dataset`) and analytical marts (`mart_species_by_h3`, `mart_threatened_species`, `mart_species_by_region_time`, `mart_taxonomic_summary`, `mart_data_quality_by_source`).
- Runs data quality assertions and generates the dbt documentation catalog.

## 5. Silver Data Quality Rules

| Reason Code | Rejection Condition |
|---|---|
| `missing_coordinates` | `decimallatitude` or `decimallongitude` is null |
| `outside_vietnam_box` | Outside coarse bounding box (latitude 6–24°N, longitude 102–118°E) |
| `outside_vietnam_border` | Inside a neighboring country's terrestrial polygon (`LAO`, `KHM`, `THA`, `CHN`, etc.) beyond a 0.04° frontier buffer |
| `country_mismatch` | GBIF `issue` contains `COUNTRY_COORDINATE_MISMATCH` |
| `invalid_coordinate_flag` | GBIF `issue` contains `ZERO_COORDINATE`, `COORDINATE_INVALID`, `COORDINATE_OUT_OF_RANGE`, `PRESUMED_SWAPPED_COORDINATE`, or `COORDINATE_REPROJECTION_SUSPICIOUS` |
| `country_or_grid_centroid` | Within 0.001° (~110 m) of known national/provincial gazetteer centroids or on an unverified integer-degree intersection |
| `high_uncertainty` | `coordinateuncertaintyinmeters > 10,000` m |
| `invalid_year` | Year earlier than 1700 or later than the ingestion year |
| `duplicate_observation` | Secondary biological copy sharing `(species, decimallatitude, decimallongitude, observed_date, recordedby)`; the lowest-uncertainty record is retained |

Records lacking a species binomial or uncertainty value are retained so higher-taxon and historical distributions remain complete.

## 6. Key Design Decisions

| Decision | Rationale | Trade-off |
|---|---|---|
| GBIF Download API over AWS public snapshot | Global Parquet snapshot is not partitioned by country; filtering locally scanned 32.5 GB in 44 min with zero output | ~17 min asynchronous preparation wait on GBIF's servers |
| Apache Iceberg with Hadoop catalog on MinIO | Zero extra catalog daemon for local development | Not intended for high-concurrency multi-writer workloads |
| Natural Earth polygon check + GBIF flags | Catches cross-border inland points inside the coarse bounding box while preserving Vietnam's coastal waters and offshore islands (Hoang Sa, Truong Sa) | 1:50m coastline resolution requires a small 0.04° frontier buffer |
| Quarantine table over `DELETE` / `WHERE` filtering | Preserves full lineage and enables per-institution data quality marts | Additional storage for quarantined rows |
| `dbt-duckdb` reading Iceberg directly | Eliminates an always-on Spark Thrift Server JVM and runs Gold builds + 50+ data tests in seconds | Single-node analytical engine |

## 7. Current Limitations

- Clean and quarantine Silver `MERGE INTO` operations execute sequentially rather than in a single multi-table transaction.
- Synonym resolution covers GBIF Backbone species mappings and IUCN Red List synonyms; external fuzzy taxonomic matching is not yet applied.
- Default credentials in `.env.example` are strictly for isolated local development.
