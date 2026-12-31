# Operations and Troubleshooting

Initial setup instructions live in [README.md](../README.md).

## Common Commands

```powershell
docker compose up -d                 # start services (add --build after Dockerfile changes)
docker compose ps                    # inspect container health and port mappings
docker compose logs -f airflow-scheduler
docker compose down                  # stop containers while preserving data volumes
docker compose down -v               # stop containers and DELETE all data volumes
```

On machines with tight RAM, run only the core pipeline services:

```powershell
docker compose stop jupyter
```

## Verification and Quality Checks

```powershell
docker compose exec airflow-scheduler pytest -q
docker compose exec airflow-scheduler ruff check src tests dags dashboard --ignore EXE002
docker compose exec airflow-scheduler dbt build --target ci --profiles-dir /opt/airflow/dbt --project-dir /opt/airflow/dbt --vars '{"use_iceberg": false}'
```

## Inspecting Iceberg Files in MinIO

The pinned MinIO image exposes the S3 API without a web console. Use `mc` inside the container:

```powershell
docker compose exec minio sh -c "mc alias set local http://localhost:9000 minioadmin minioadmin; mc ls --recursive local/warehouse"
```

## Rerunning Failed Tasks

In the Airflow UI: open the DAG -> **Grid** -> click the task square -> **Clear task**.
`load_bronze` and `fetch_archive` are idempotent and reuse extracted local files when `_SUCCESS`
is present.

To reuse an existing GBIF server-side export across environments, set `GBIF_DOWNLOAD_KEY` in `.env`
and run `docker compose up -d` to reload environment variables.

## Exporting Gold Database for Local Dashboard

```powershell
mkdir data -Force
docker compose cp airflow-scheduler:/opt/airflow/data/gold.duckdb ./data/gold.duckdb
streamlit run dashboard/app.py
```

## Known Issues and Resolutions

| Symptom | Root Cause | Resolution |
|---|---|---|
| Cannot connect to Docker daemon | Docker Desktop is stopped | Start Docker Desktop and wait until healthy |
| `port is already allocated` | Host port conflict | Change `AIRFLOW_PORT` in `.env` (e.g. `8089`) |
| `UNABLE_TO_INFER_SCHEMA` / `CANNOT_READ_FILE_FOOTER` | 0-byte Parquet shards in GBIF archives | Filtered out automatically in `list_parquet_files` |
| `SparkUpgradeException: READ_ANCIENT_DATETIME` | Specimen dates prior to 1582 | Configured `datetimeRebaseModeInRead=CORRECTED` |
| `OutOfMemoryError` or WSL2 swap thrashing | Oversized Spark thread count or Arrow batches | Bound `SPARK_DRIVER_MEMORY`, `SPARK_CORES`, and `maxRecordsPerBatch=10000` |
| `pull access denied` for official MinIO image | Upstream image removed from public Docker Hub | Pinned `bitnamilegacy/minio:2025.7.23` |
| Docker API returns HTTP 500 or tasks stall | Host RAM exhaustion or bloated Docker virtual disk | Stop unused containers and prune Docker build cache |

## Reclaiming Docker Disk Space on Windows (WSL2)

```powershell
docker system df          # inspect space usage by images, cache, and volumes
docker builder prune -f   # remove build cache
docker image prune -f     # remove dangling images
```

The commands above never touch named volumes. Avoid `--volumes` unless you intend to wipe the lakehouse.

WSL2 virtual disks (`docker_data.vhdx`) do not shrink automatically. To return free blocks to Windows:

1. While Docker Desktop is running: `wsl -d docker-desktop -e sh -c "fstrim -av"`
2. Quit Docker Desktop and run `wsl --shutdown`.
3. Open PowerShell as Administrator and compact the virtual disk via `diskpart`:

```text
select vdisk file="%LOCALAPPDATA%\Docker\wsl\disk\docker_data.vhdx"
attach vdisk readonly
compact vdisk
detach vdisk
exit
```

If `diskpart` does not expand `%LOCALAPPDATA%`, substitute the full path explicitly.
