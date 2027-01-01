# Benchmarks and Storage Optimization

All figures below were measured locally on Docker Compose (MinIO + Spark 3.5 local mode with
`SPARK_DRIVER_MEMORY=2g`, `SPARK_CORES=2`, and DuckDB 2.0.1) against the Vietnam GBIF + IUCN
Red List dataset.

## 1. Pipeline Execution & Incremental Delta (`lake.ops.pipeline_runs`)

Comparing two consecutive GBIF snapshots (`0005740-261203113834103` with `1,490,350` rows vs.
`0030087-261214114630708` with `1,494,351` rows):

| Pipeline | Mode | Input / Delta Rows | Outcome | Runtime |
|---|---|---:|---|---:|
| `bronze_gbif` | `partition_overwrite` | 1,494,351 | Written to `lake.bronze.gbif_occurrence` | 26.9 s |
| `silver_occurrence` | `full` (baseline) | 1,490,350 | 1,090,156 clean + 400,194 quarantine | 140.6 s |
| `silver_occurrence` | `incremental` (`MERGE INTO`) | 24,725 (1.65% changed) | 5,802 inserted, 17,122 updated, 1,801 deleted | 136.2 s |
| `maintenance_iceberg` | `compact_and_expire` (pass 1) | 4,479,052 | Binpack/sort + manifest rewrite + snapshot expiry | 85.0 s |
| `maintenance_iceberg` | `compact_and_expire` (pass 2, `rewrite_all=true`) | 4,479,052 | Re-sorted rewrite across all 3 Iceberg tables | 39.0 s |

> **Observation on incremental Silver:** Computing the SHA-256 content diff across `1.49M` rows
> reduced the expensive spatial/H3 UDF workload from `1,490,350` rows to `24,725` rows (1.65%).
> End-to-end Spark runtime stayed near ~136 s because full-table SHA-256 hashing and Iceberg
> `MERGE INTO` metadata/copy-on-write on a single `35 MB` Parquet file still rewrite the target file.
> Incremental savings scale proportionally once the Silver table grows to multi-gigabyte regional
> or global sizes.

## 2. Iceberg Storage Layout After Compaction & Sorting

Target file size: `32 MB` (`33,554,432` bytes). Silver clean records are sorted by
`h3_res5 ASC NULLS LAST, year ASC NULLS LAST`; quarantine records are sorted by
`_download_key ASC NULLS LAST`.

| Table | Files | Records | Total Size | Avg File Size | Snapshots |
|---|---:|---:|---:|---:|---:|
| `lake.bronze.gbif_occurrence` | 2 | 2,984,701 | 100.05 MB | 50.02 MB | 3 |
| `lake.silver.occurrence` | 1 | 1,094,108 | 34.68 MB | 34.68 MB | 8 |
| `lake.silver.occurrence_quarantine` | 1 | 400,243 | 13.78 MB | 13.78 MB | 6 |

## 3. Post-Compaction Query Latency (Spark 3.5 Local)

Measured on `lake.silver.occurrence` (`1,094,108` rows in 1 sorted `34.68 MB` Parquet file):

| Query | Pattern | Result Rows | Elapsed |
|---|---|---:|---:|
| `point_lookup_h3` | Single `h3_res5` cell aggregation | 1 | 1.684 s |
| `range_filter_year` | `year BETWEEN 2020 AND 2024` by `kingdom` | 9 | 0.948 s |
| `full_taxonomic_agg` | Full scan `GROUP BY family` | 3,726 | 1.455 s |

## 4. Engineering Takeaways

- **Compaction eliminates small-file drift:** Repeated `MERGE INTO` and `overwritePartitions`
  operations fragment tables into small Parquet shards; `rewrite_data_files` consolidates Silver
  back into a single `34.68 MB` file (`31.7 bytes/row` compressed).
- **Sort order vs. dataset size:** At `~35 MB`, the entire Silver table fits inside one Parquet
  file, so file-level data skipping does not reduce the number of files opened (`1/1`). Row-group
  min/max statistics on `(h3_res5, year)` still keep range scans under `1.0 s`, and multi-file
  skipping will activate automatically once regional expansion exceeds `32 MB`.
