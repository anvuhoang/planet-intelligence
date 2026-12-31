# Roadmap chi tiết: Planet Intelligence

Trạng thái: ✅ xong · 🔄 đang làm · ⬜ chưa làm

Tầm nhìn và phạm vi nằm ở [vision.md](vision.md). File này theo dõi việc cụ thể của từng phase.
Chỉ chuyển phase khi phase trước **chạy được, có test và có tài liệu**.

| Phase | Nội dung | Trạng thái | Ước tính* |
|---|---|---|---|
| 1. Core | Nền tảng và Bronze GBIF | 🔄 xong CI & pre-commit; còn lịch chạy & metadata | 3 tuần |
| 2. Wildlife | Silver, Gold, IUCN, benchmark | 🔄 Silver đợt 1 & 2 (H3), Gold (dbt) & Dashboard đã chạy thật | 6 tuần |
| 3. Earth | Khí hậu, nối với Wildlife | ⬜ | 4-5 tuần |
| 4. Hardening | Dashboard, cloud, demo | ⬜ | 3 tuần |

\*Bán thời gian, 10-15 giờ/tuần. Là ước đoán.

## Thứ tự làm tiếp
1. ✅ CI (GitHub Actions) & pre-commit
2. ✅ Gold bằng dbt & H3 geospatial (chạy thật trên 1,09 triệu dòng sạch, 45 dbt tests pass)
3. ✅ Dashboard trên Gold (bản đồ lục giác H3, xu hướng thời gian/tỉnh, chất lượng dữ liệu)
4. Incremental ingestion (`MERGE INTO`) & IUCN Red List
5. Khí hậu (Phase 3 — join theo `h3_res5 × month`)

## Câu hỏi nghiệp vụ
1. Số loài quan sát theo vùng và thời gian ở Việt Nam?
2. Loài nguy cấp (IUCN) tập trung ở đâu (heatmap)?
3. Khí hậu ảnh hưởng thế nào đến mùa quan sát của các loài?
4. Chất lượng dữ liệu theo nguồn đóng góp (thiếu tọa độ, sai ngày, trùng lặp)?

## Tech stack
| Lớp | Chọn | Ghi chú |
|---|---|---|
| Orchestration | Apache Airflow 2.10 | LocalExecutor + Postgres |
| Xử lý | PySpark 3.5 | local[*] trước, cluster khi scale |
| Lakehouse | Apache Iceberg (Hadoop catalog) | trên MinIO, sau đó S3/GCS |
| Khám phá dữ liệu | JupyterLab | cổng 8888, chỉ truy cập từ máy local |
| Transform | dbt | Gold layer, tests, docs |
| Địa không gian | H3, PostGIS | |
| Dashboard | Superset / Metabase / Streamlit + Folium | chốt ở Phase 4 |
| Chất lượng | quarantine + dbt tests | |
| Hạ tầng, CI/CD | Docker Compose → Terraform, GitHub Actions | |

## Phase 1: Core

- ✅ Cấu trúc repo, Docker Compose (MinIO + Postgres + Airflow), cấu hình `.env`
- ✅ SparkSession + Iceberg + S3A
- ✅ DAG `bronze_gbif` dùng GBIF Download API:
  `request_download → wait_for_download → fetch → load_bronze`
- ✅ Chạy thật: **1.490.350 dòng** Việt Nam, file tải 308 MB, GBIF chuẩn bị khoảng 17 phút
- ✅ Test đơn vị cho phần tải file, cấu hình và DAG
- ✅ CI: GitHub Actions chạy ruff, pytest và dbt build (seed mode) mỗi lần push
- ⬜ Ingestion dùng chung giao diện cho nhiều nguồn (làm khi thêm nguồn thứ hai)
- ✅ `pre-commit` (ruff)
- ⬜ Lưu metadata mỗi lần chạy (`run_id`, số dòng vào/ra, thời gian)
- ⬜ Lịch chạy hàng tháng cho DAG

## Phase 2: Wildlife

### Silver đợt 1 ✅
- ✅ DAG `silver_occurrence`, bảng `lake.silver.occurrence` và `occurrence_quarantine`
- ✅ Chỉ lấy lần tải GBIF mới nhất, khử trùng theo `gbifid`
- ✅ Loại: thiếu tọa độ, ngoài khung Việt Nam, GBIF gắn cờ sai quốc gia,
  độ không chắc chắn trên 10 km, năm vô lý
- ✅ Tạo cột `observed_date`; giữ dòng thiếu `species` để thống kê theo họ, chi
- ✅ Bảng đếm số dòng bị loại theo từng lý do (xem "Số liệu đã đo")

### Silver đợt 2 🔄
- ⬜ Chuẩn hóa taxonomy (đồng nghĩa từ GBIF Backbone API)
- ✅ Khử trùng nâng cao (cùng loài, tọa độ, ngày quan sát, người ghi → đưa bản sao phụ vào quarantine với lý do `duplicate_observation`)
- ✅ Gắn ô lục giác H3 (`h3_res5` ~253 km² và `h3_res7` ~5,16 km²)
- ✅ Phát hiện tọa độ trùng tâm quốc gia Việt Nam (16°10'N, 107°50'E) và giao điểm lưới độ nguyên không có độ sai số; còn biên giới đa giác chi tiết làm sau
- ✅ Khôi phục `observed_date`, `year`, `month` từ `eventdate` (tránh tạo đỉnh giả ngày 01/01 với khoảng cả năm/cả tháng)

### Gold bằng dbt
- ✅ Cài dbt (`dbt-duckdb` đọc Iceberg trên MinIO), DAG `gold_dbt`
- ✅ Mô hình: `fact_observation`, `dim_species`, `dim_location` (có `h3_res5`, `h3_res7`), `dim_time`, `dim_dataset`
- ✅ Marts: `mart_species_by_h3`, `mart_species_by_region_time`, `mart_data_quality_by_source`, `mart_taxonomic_summary`
- ⬜ IUCN Red List (token API), join trạng thái bảo tồn vào `dim_species`
- ✅ dbt tests (45 tests: `not_null`, `unique`, `relationships`, `accepted_values`)
- ✅ Chạy `gold_dbt` trên dữ liệu Silver thật (build 11 models trong 8,3s; 45 tests trong 4,0s)

### Dashboard nhỏ (ngay sau Gold)
- ✅ Đọc mart Gold (`dashboard/app.py` bằng Streamlit + Plotly + H3): bản đồ lục giác H3 theo độ giàu loài / số lượt quan sát, thống kê năm/tỉnh/họ và chất lượng dữ liệu
- ⬜ Ảnh chụp màn hình trong README

### Incremental ingestion
- ⬜ Tải GBIF định kỳ, so với lần trước và chỉ xử lý bản ghi mới, đổi hoặc bị xóa
- ⬜ Silver cập nhật bằng `MERGE INTO` thay vì dựng lại toàn bộ
- ⬜ Xử lý thay đổi schema (thêm, mất cột)

### Mở rộng và benchmark
- ⬜ Mở rộng ngoài Việt Nam, đo thời gian và dung lượng
- ⬜ Tối ưu: partitioning, kích thước file, compaction Iceberg, broadcast join
- ⬜ Benchmark trước/sau, ghi vào `docs/benchmarks.md`

**Xong khi:** có bảng chất lượng, dbt tests pass, có số liệu benchmark.

## Phase 3: Earth
- ⬜ Chọn nguồn khí hậu (ERA5, NOAA, WorldClim) sau khi thử thực tế
- ⬜ Bronze và Silver cho khí hậu
- ⬜ Join với Wildlife theo ô H3 và tháng
- ⬜ Phân tích mùa quan sát; ghi rõ giới hạn (tương quan không phải nhân quả)

**Xong khi:** trả lời được câu hỏi nối hai domain bằng bảng hoặc biểu đồ.

## Phase 4: Hardening
- ⬜ Nạp mart Gold vào PostGIS, hoàn thiện dashboard (bản nhỏ làm từ Phase 2)
- ⬜ Giám sát và cảnh báo
- ⬜ Terraform, chuyển MinIO → S3/GCS, đặt budget alert
- ⬜ CI thêm dbt test và build image
- ⬜ README tiếng Anh, sơ đồ kiến trúc, video demo

**Xong khi:** có link demo, repo sạch.

## Số liệu đã đo
| Bước | Số liệu |
|---|---|
| Bronze | 1.490.350 dòng, file tải 308 MB |
| Silver (đợt 2 + H3), đạt | 1.091.071 dòng (73,2%), phủ 1.924 ô `h3_res5` và 15.117 ô `h3_res7` |
| Silver (đợt 2), quarantine | 399.279 dòng (26,8%) |
| Thiếu tọa độ (`missing_coordinates`) | 310.137 |
| Trùng lặp quan sát sinh học (`duplicate_observation`) | 51.194 |
| Độ không chắc chắn trên 10 km (`high_uncertainty`) | 27.517 |
| GBIF gắn cờ sai quốc gia (`country_mismatch`) | 8.142 |
| Cờ tọa độ bất thường của GBIF (`invalid_coordinate_flag`) | 4.550 |
| Ngoài khung Việt Nam (`outside_vietnam_box`) | 3.632 |
| Tâm quốc gia / giao điểm lưới độ nguyên (`country_or_grid_centroid`) | 2.577 |
| Năm vô lý (`invalid_year`) | 3 |
| Gold (`dbt-duckdb`) | 11 models chạy trong 8,3 giây; 45 data tests pass trong 4,0 giây |

Một dòng có thể dính nhiều lý do, nên tổng theo lý do lớn hơn số dòng quarantine.

## Chỉ số hiệu năng cần đo tiếp
- Thời gian chạy end-to-end và dung lượng lưu trữ từng tầng
- Mức giảm thời gian sau khi tối ưu (partitioning, compaction)
- Chi phí vận hành mỗi tháng khi đưa lên cloud

## Bài học (nhật ký)
- **Snapshot GBIF trên AWS không chia theo quốc gia.** Lọc `VN` buộc Spark quét gần cả dataset:
  chạy 44 phút, tải 32,5 GB mà chưa ghi được dòng nào. → Dùng Download API để lọc phía nguồn.
- **Output của GBIF có file Parquet rỗng (0 byte)** làm Spark dừng khi suy ra schema. → Lọc trước khi đọc.
- **Nhãn `countrycode = VN` không đảm bảo tọa độ đúng.** Khung chữ nhật bỏ sót 4.512 dòng mà cờ của
  GBIF bắt được. → Dùng cả hai.
- Spark local cần heap đủ lớn (`SPARK_DRIVER_MEMORY=4g`) và ít luồng (`SPARK_CORES=4`).
- **Máy cạn đĩa và RAM làm Docker treo** (Silver chạy 69 phút thay vì dưới 1 phút). Cache build của
  Docker phình nhanh; xóa xong phải `fstrim` rồi mới `compact` được file `.vhdx`.

## Rủi ro và cách tránh
| Rủi ro | Cách tránh |
|---|---|
| Phạm vi phình ra | Ocean và Astronomy chỉ là hướng phát triển |
| Mở rộng dữ liệu quá sớm | Phát triển trên Việt Nam, chỉ mở rộng khi pipeline đã đúng |
| Quên chi phí cloud | Local-first, budget alert ngay khi tạo tài khoản |
| Chỉ có pipeline, không có sản phẩm cuối | Dashboard và demo là bắt buộc |
| Thiếu số liệu đối chiếu khi tối ưu | Ghi lại số đo ngay sau mỗi lần chạy |
