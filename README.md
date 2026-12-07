# Biodiversity Lakehouse

End-to-end biodiversity lakehouse: **GBIF / iNaturalist → Spark + Iceberg → dbt → geospatial dashboard**.

Repo này là nền tảng của **Planet Intelligence**, một lakehouse dùng chung cho dữ liệu khoa học
(Wildlife → Earth → mở rộng). Phạm vi và các phase: [docs/vision.md](docs/vision.md).

> **Trạng thái:** tuần 1/10. Bronze đã chuyển sang GBIF Download API (code và test đơn vị xong); **chưa chạy
> thật** vì cần tài khoản gbif.org. Cách cũ (quét snapshot AWS) quá chậm nên đã bỏ.
> Xem [docs/roadmap.md](docs/roadmap.md) để biết tiến độ chi tiết và bài học.

## Mục tiêu
Pipeline lakehouse xử lý dữ liệu quan sát loài toàn cầu, trả lời:
1. Số loài quan sát theo vùng và thời gian ở Việt Nam / Đông Nam Á?
2. Loài nguy cấp (IUCN) tập trung ở đâu?
3. Khí hậu ảnh hưởng thế nào đến mùa quan sát của chim di cư?
4. Chất lượng dữ liệu theo nguồn đóng góp ra sao?

## Kiến trúc
```
GBIF Download API ─────────────┐
iNaturalist open data ─────────┤
IUCN Red List API ─────────────┼→ Bronze → Silver → Gold (dbt) → PostGIS/BigQuery → Dashboard / API
Khí hậu (WorldClim / ERA5) ────┘   Iceberg + Spark (MinIO → S3/GCS)
        Airflow (orchestration) · dbt tests + Great Expectations · Terraform · GitHub Actions
```
Chi tiết và quyết định thiết kế: [docs/architecture.md](docs/architecture.md).

## Stack
| Lớp | Công nghệ | Trạng thái |
|---|---|---|
| Orchestration | Apache Airflow 2.10 (LocalExecutor + Postgres) | ✅ |
| Xử lý | PySpark 3.5.3 (`local[*]`) | ✅ |
| Lakehouse | Apache Iceberg 1.6.1 (Hadoop catalog) | ✅ |
| Lưu trữ | MinIO (S3 local) | ✅ |
| Transform | dbt | ⬜ tuần 5 |
| Địa không gian | H3, PostGIS | ⬜ tuần 4, 8 |
| Dashboard | Superset / Metabase / Streamlit | ⬜ tuần 8 |
| Hạ tầng | Docker Compose → Terraform | Docker ✅ |

## Yêu cầu
- Docker Desktop (đang chạy), khoảng 8 GB RAM cho Docker
- Kết nối internet (tải JAR cho Spark và đọc dữ liệu GBIF)

## Chạy nhanh
```powershell
copy .env.example .env          # lần đầu (Windows PowerShell: Copy-Item .env.example .env)
docker compose up -d --build    # build và chạy MinIO + Postgres + Airflow
```
- **Airflow UI:** http://localhost:8088 (đăng nhập `airflow` / `airflow`) → DAG `bronze_gbif` → ▶ Trigger DAG
  (đổi cổng bằng `AIRFLOW_PORT` trong `.env`)
- **MinIO S3 API:** http://localhost:9000 (user/password: `minioadmin` / `minioadmin`)

Lần đầu Spark tải các JAR (Iceberg, hadoop-aws) nên chậm hơn bình thường. Dừng: `docker compose down`
(thêm `-v` để xóa cả dữ liệu).

Có `make` thì dùng: `make up`, `make down`, `make logs`, `make shell`, `make test`, `make lint`.

### Kiểm tra dữ liệu trong MinIO
MinIO bản hiện tại **không có giao diện web** (cổng 9001 không phục vụ gì), nên dùng lệnh:
```powershell
docker compose exec minio sh -c "mc alias set l http://localhost:9000 minioadmin minioadmin; mc ls --recursive l/warehouse"
```

### Chạy test
```powershell
docker compose exec airflow-scheduler pytest -q
```

## Cấu hình (`.env`)
| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `GBIF_USER` / `GBIF_PASSWORD` | (trống) | Tài khoản gbif.org (miễn phí). Chỉ điền vào `.env`, không commit |
| `GBIF_COUNTRY` | `VN` | Mã quốc gia ISO, GBIF lọc ở phía họ |
| `GBIF_DOWNLOAD_KEY` | (trống) | Dùng lại một download đã có; bỏ trống để tạo yêu cầu mới |
| `S3_ENDPOINT` | `http://minio:9000` | Endpoint S3 (MinIO trong Docker) |
| `WAREHOUSE_BUCKET` / `RAW_BUCKET` | `warehouse` / `raw` | Bucket do MinIO tự tạo khi khởi động |

## Cấu trúc thư mục
```
src/biodiversity_lakehouse/
  config.py            cấu hình (đọc từ .env)
  spark.py             SparkSession + Iceberg + S3A
  ingestion/gbif_download.py  yêu cầu, chờ, tải và giải nén GBIF download
  ingestion/gbif.py    Bronze: Parquet đã tải -> Iceberg (ghi idempotent theo _download_key)
dags/
  bronze_gbif.py       DAG Airflow: ingest GBIF -> Iceberg Bronze
tests/                 pytest (gồm kiểm tra DAG import)
dbt/                   Gold layer (tuần 5)
docs/
  architecture.md      kiến trúc và quyết định thiết kế
  roadmap.md           roadmap 10 tuần chi tiết```

## Roadmap tóm tắt
| Giai đoạn | Tuần | Nội dung | Trạng thái |
|---|---|---|---|
| 1. Nền móng | 1-2 | Docker env, Bronze GBIF (VN) | 🔄 |
| 2. Core pipeline | 3-5 | Incremental, Silver (taxonomy, geo, dedup, H3), Gold bằng dbt, IUCN | ⬜ |
| 3. Scale | 6-7 | Toàn cầu, tối ưu + benchmark, khí hậu, data quality | ⬜ |
| 4. Sản phẩm | 8-10 | Serving + dashboard, Terraform, CI/CD, demo | ⬜ |

## Xử lý sự cố (đã gặp khi dựng)
| Triệu chứng | Nguyên nhân | Cách xử lý |
|---|---|---|
| `docker compose` báo không kết nối được Docker API | Docker Desktop chưa chạy | Bật Docker Desktop, chờ trạng thái chạy |
| `pull access denied for minio/minio` hoặc `401` từ quay.io | MinIO không còn đăng image chính thức | Dùng `bitnamilegacy/minio:2025.7.23` (đã cấu hình) |
| `apt-get ... exit code: 100` khi build | `python:3.11-slim` mới không có OpenJDK 17 | Base image `python:3.11-slim-bookworm` (đã cấu hình) |
| Không đăng nhập được MinIO ở `localhost:9001` | Bản MinIO này không còn giao diện web | Dùng `mc` như phần "Kiểm tra dữ liệu" |
| `SparkUpgradeException: READ_ANCIENT_DATETIME` | GBIF có ngày trước 1582 | Đặt `datetimeRebaseModeInRead=CORRECTED` (đã cấu hình trong `spark.py`) |
| `ports are not available ... 8080` khi chạy Airflow | Cổng bị Windows chặn/chiếm | Dùng cổng 8088 (mặc định), đổi bằng `AIRFLOW_PORT` |
| Quét snapshot GBIF trên AWS quá chậm (44 phút, 32,5 GB, chưa ghi được dòng nào) | Snapshot không chia theo quốc gia, Spark phải quét gần hết | Dùng GBIF Download API (lọc `country` ở phía GBIF) |

## Lưu ý
- Dữ liệu GBIF có nhiều license (CC0, CC-BY, CC-BY-NC). Giữ cột `license` và ghi nguồn khi công bố kết quả.
- Chỉ mở rộng ra nhiều quốc gia hoặc toàn cầu từ tuần 6, sau khi pipeline đã đúng trên dữ liệu Việt Nam.
- `.env` không được commit (đã nằm trong `.gitignore`).
