# Roadmap chi tiết: Biodiversity Lakehouse (10 tuần, ~10-15 giờ/tuần)

Trạng thái: ✅ xong · 🔄 đang làm · ⬜ chưa làm

## Mục tiêu
Xây pipeline lakehouse end-to-end xử lý dữ liệu quan sát loài toàn cầu (GBIF, iNaturalist, IUCN, khí hậu),
trả lời 4 câu hỏi nghiệp vụ, có dashboard và demo public, đủ nổi bật cho CV Data Engineering.

### Câu hỏi nghiệp vụ
1. Số loài quan sát theo vùng và thời gian ở Việt Nam và Đông Nam Á?
2. Loài nguy cấp (IUCN) tập trung ở đâu (heatmap)?
3. Nhiệt độ/lượng mưa ảnh hưởng thế nào đến mùa quan sát của chim di cư?
4. Chất lượng dữ liệu theo nguồn đóng góp (thiếu tọa độ, sai ngày, trùng lặp)?

**Phạm vi:** lấy toàn cầu để chứng minh quy mô, phân tích sâu Việt Nam và Đông Nam Á.

## Tech stack
| Lớp | Chọn | Ghi chú |
|---|---|---|
| Orchestration | Apache Airflow 2.10 | LocalExecutor + Postgres; phổ biến nhất trong tin tuyển dụng (đã cân nhắc Dagster) |
| Xử lý | PySpark 3.5 | local[*] trước, cluster khi scale |
| Lakehouse | Apache Iceberg (Hadoop catalog) | trên MinIO, sau đó S3/GCS |
| Transform | dbt | Gold layer, tests, docs |
| Địa không gian | H3, GeoParquet, PostGIS/Sedona | |
| Serving | PostgreSQL + PostGIS hoặc BigQuery | chốt ở tuần 8 |
| Dashboard | Superset / Metabase / Streamlit + Folium | |
| Chất lượng | dbt tests + Great Expectations | |
| Hạ tầng | Docker Compose → Terraform | cloud chỉ ở tuần 9 |
| CI/CD | GitHub Actions | |

## Giai đoạn 1: Nền móng (tuần 1-2)

### Tuần 1: dựng môi trường và khảo sát
- ✅ Cấu trúc repo, Docker Compose (MinIO + Postgres + Airflow), DAG `bronze_gbif`, Makefile, cấu hình `.env`
- ✅ SparkSession + Iceberg + S3A, asset Bronze `bronze_gbif_occurrence`
- ✅ Đã xác nhận snapshot GBIF `2025-01-01` truy cập được
- ❌ Bronze bằng cách đọc thẳng snapshot AWS S3 (lọc `countrycode='VN'`): chạy 44 phút, tải 32,5 GB,
  chưa ghi được dòng nào (xem "Bài học" bên dưới). Đã dừng.
- ✅ Code Bronze đổi sang **GBIF Download API** (nhánh `feat/bronze-ingestion`), 7 test đơn vị pass; **chưa chạy thật**
- 🔄 **Việc tiếp theo (cũ):** đổi sang **GBIF Download API** (lọc `country=VN` phía GBIF, tải Parquet nhỏ),
  cần tài khoản gbif.org; để mật khẩu trong `.env`, không gửi trong chat
- ⬜ Khảo sát schema GBIF, license (CC0/CC-BY/CC-BY-NC), cột `issue`
- ⬜ Chốt 4 câu hỏi nghiệp vụ ở trên

### Tuần 2: Bronze đầy đủ cho Việt Nam
- ⬜ Chạy Bronze cho toàn bộ bản ghi Việt Nam (`GBIF_LIMIT=0`), ghi lại số dòng và thời gian
- ⬜ Notebook/script khám phá: tỷ lệ null, phân bố theo năm, loại bản ghi, nguồn (`datasetkey`)
- ⬜ Thêm `pre-commit` (ruff), test cho `ingestion/gbif.py`
- ✅ **Mốc:** `docker compose up` chạy môi trường, đọc được dữ liệu GBIF VN bằng Spark

## Giai đoạn 2: Core pipeline (tuần 3-5)

### Tuần 3: ingestion tự động
- ⬜ Incremental theo snapshot hàng tháng (so sánh `_snapshot`, chỉ xử lý snapshot mới)
- ⬜ Partition Bronze theo `_snapshot` và `countrycode`, kiểm tra kích thước file
- ⬜ Lưu metadata mỗi lần chạy (`run_id`, số dòng vào/ra, thời gian)
- ⬜ Lên lịch hàng tháng cho DAG Airflow (`schedule`, tham số snapshot theo `logical_date`)

### Tuần 4: Silver layer
- ⬜ Chuẩn hóa taxonomy (tên khoa học, xử lý đồng nghĩa, hạng phân loại)
- ⬜ Validate tọa độ: loại (0,0), tọa độ ngoài biên giới quốc gia, trùng tâm quốc gia/tỉnh, độ không chắc chắn quá lớn
- ⬜ Chuẩn hóa ngày (`eventdate`, `year`, `month`, `day`), xử lý ngày không hợp lệ
- ⬜ Khử trùng lặp (`gbifid`, `occurrenceid`, cùng loài-địa điểm-thời gian-người ghi)
- ⬜ Gắn ô H3 (độ phân giải 5-8), lưu lý do loại bản ghi vào bảng quarantine
- ⬜ **Mốc:** Silver có bảng chất lượng (số bản ghi bị loại theo từng lý do)

### Tuần 5: Gold bằng dbt
- ⬜ Cài dbt (dbt-spark hoặc dbt-duckdb đọc Iceberg), `dbt docs`
- ⬜ Mô hình: `fact_observation`, `dim_species`, `dim_location` (H3), `dim_time`, `dim_dataset`
- ⬜ Marts: số loài theo vùng/thời gian, chất lượng theo nguồn
- ⬜ Thêm nguồn IUCN Red List (token API), join trạng thái bảo tồn vào `dim_species`
- ⬜ dbt tests (not_null, unique, relationships, accepted_values)
- ⬜ **Mốc:** Gold truy vấn được, có tài liệu dbt

## Giai đoạn 3: Scale và làm giàu (tuần 6-7)

### Tuần 6: mở rộng ra toàn cầu (phần ghi điểm nhất)
- ⬜ Chạy toàn bộ snapshot (hàng trăm triệu đến hơn một tỷ dòng)
- ⬜ Chuyển Spark sang cluster (master + worker trong compose) hoặc tăng tài nguyên
- ⬜ Tối ưu: partitioning hợp lý, kích thước file mục tiêu, compaction Iceberg (`rewrite_data_files`),
  broadcast join, bỏ cột không cần, AQE
- ⬜ **Benchmark trước/sau** và ghi vào `docs/benchmarks.md` (thời gian, dung lượng, số file, chi phí)

### Tuần 7: khí hậu và chất lượng dữ liệu
- ⬜ Thêm dữ liệu khí hậu (WorldClim hoặc ERA5), join không-thời gian theo ô H3 và tháng
- ⬜ Great Expectations hoặc data contract cho Bronze/Silver
- ⬜ Cảnh báo khi test fail (Slack/email) và dashboard chất lượng
- ⬜ **Mốc:** pipeline chạy trên toàn bộ dữ liệu, có bảng benchmark

## Giai đoạn 4: Sản phẩm và vận hành (tuần 8-10)

### Tuần 8: serving và dashboard
- ⬜ Chọn serving (PostGIS hoặc BigQuery), nạp các mart Gold
- ⬜ Dashboard: heatmap phân bố loài, xu hướng theo thời gian, loài nguy cấp, trang chất lượng dữ liệu
- ⬜ (Tuỳ chọn) API đơn giản truy vấn theo loài/vùng

### Tuần 9: hạ tầng và CI/CD
- ⬜ Terraform dựng hạ tầng cloud (free tier), chuyển endpoint MinIO → S3/GCS
- ⬜ GitHub Actions: ruff, pytest, dbt test, build image
- ⬜ Đặt budget alert, ghi lại chi phí hàng tháng

### Tuần 10: đóng gói
- ⬜ README chuẩn: sơ đồ kiến trúc, quyết định thiết kế, số liệu
- ⬜ Video demo 2-3 phút, bài blog ngắn
- ⬜ Viết mục CV (xem mẫu bên dưới), ghim repo, đặt topics GitHub
- ⬜ **Mốc:** link demo public, repo sạch

## Số liệu cần đo để ghi CV
- Số dòng xử lý, dung lượng (GB), thời gian chạy end-to-end
- Mức giảm thời gian/chi phí sau tối ưu (ví dụ "giảm X% thời gian query nhờ partition + compaction")
- Số test chất lượng dữ liệu; tỷ lệ bản ghi bị loại ở từng bước và lý do
- Chi phí cloud mỗi tháng

### Mẫu dòng CV (điền số thật sau khi làm xong)
> Built an end-to-end biodiversity lakehouse ingesting X M GBIF/iNaturalist records (Y GB) with PySpark,
> Iceberg and dbt; orchestrated with Airflow, deployed via Terraform + GitHub Actions; reduced query time
> by Z% through partitioning/compaction; implemented N data-quality checks and geospatial (H3) analytics.

## Bài học (nhật ký)
- **Snapshot GBIF trên AWS không chia theo quốc gia.** Lọc `VN` buộc Spark quét gần hết hàng trăm GB;
  `limit(N)` còn khiến Spark đọc tuần tự một task. Nút thắt là mạng (~0,7 GB/phút), không phải CPU.
  → Dùng GBIF Download API để lọc phía nguồn.
- Spark local cần heap đủ lớn (`SPARK_DRIVER_MEMORY=4g`) và ít luồng (`SPARK_CORES=4`), nếu không bị
  `OutOfMemoryError` khi đọc Parquet của GBIF.
- Số liệu mạng đo bằng `docker stats` (NetIO), không phải số của Spark.

## Rủi ro và cách tránh
| Rủi ro | Cách tránh |
|---|---|
| Ôm quá nhiều nguồn dữ liệu | Làm GBIF hoàn chỉnh rồi mới thêm nguồn khác |
| Tải toàn bộ dữ liệu quá sớm | Phát triển trên subset (VN, `GBIF_LIMIT`), chỉ mở rộng ở tuần 6 |
| Quên chi phí cloud | Local-first, budget alert ngay khi tạo tài khoản |
| Chỉ có pipeline, không có sản phẩm cuối | Dashboard và demo public là bắt buộc |
| Số liệu không có để ghi CV | Ghi benchmark ngay khi đo, không đợi tuần 10 |
