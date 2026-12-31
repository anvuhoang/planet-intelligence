# Kiến trúc

Tài liệu mô tả hệ thống **đang chạy**. Phần chưa làm được ghi rõ là "dự kiến".
Xem thêm: [vision.md](vision.md) · [roadmap.md](roadmap.md) · [operations.md](operations.md)

## 1. Tổng quan

```mermaid
flowchart LR
    API[GBIF Download API] -->|zip| VOL[(Volume gbif-data<br/>Parquet)]
    VOL -->|Spark| BZ[(bronze.gbif_occurrence)]
    BZ -->|Spark| SV[(silver.occurrence)]
    BZ -->|Spark| QR[(silver.occurrence_quarantine)]
    SV -.dự kiến.-> GD[(Gold, dbt)]
    GD -.dự kiến.-> DB[Dashboard]
```

Các bảng là bảng Apache Iceberg, file nằm trong MinIO, bucket `warehouse`.

## 2. Thành phần

| Dịch vụ (Docker Compose) | Vai trò |
|---|---|
| `airflow-webserver` | Giao diện Airflow, cổng `AIRFLOW_PORT` (mặc định 8088) |
| `airflow-scheduler` | Lập lịch và chạy task. Spark chạy ngay trong container này |
| `airflow-init` | Khởi tạo database và tài khoản quản trị, chạy một lần |
| `postgres` | Lưu trạng thái của Airflow. Không chứa dữ liệu khoa học |
| `minio` | Lưu trữ tương thích S3 cho các bảng Iceberg |
| `jupyter` | JupyterLab để khám phá dữ liệu, chỉ mở trên `127.0.0.1:8888` |

| Volume | Nội dung | Mất thì sao |
|---|---|---|
| `minio-data` | Các bảng Bronze và Silver | Chạy lại hai DAG |
| `gbif-data` | File GBIF đã giải nén | Tải lại từ GBIF |
| `postgres-data` | Lịch sử chạy của Airflow | Mất lịch sử |
| `spark-ivy` | Thư viện JAR của Spark | Tự tải lại |
| `airflow-logs` | Log của task | Mất log |

## 3. Tổ chức code

```
dags/                          chỉ điều phối: nối task, không chứa logic
src/biodiversity_lakehouse/
  config.py                    Settings đọc từ .env
  spark.py                     build_spark(): Spark + Iceberg + S3A
  ingestion/gbif_download.py   gọi API GBIF, tải và giải nén (không dùng Spark)
  ingestion/gbif.py            ghi Bronze
  silver/occurrence.py         quy tắc làm sạch
tests/                         test đơn vị và test nạp DAG
```

Logic nằm ở `src/` nên test được mà không cần chạy Airflow. DAG import thư viện bên trong task để
scheduler đọc file nhanh.

## 4. Luồng Bronze (DAG `bronze_gbif`)

| Task | Việc làm | Trả về |
|---|---|---|
| `request_download` | Gửi yêu cầu `COUNTRY = VN`, định dạng `SIMPLE_PARQUET`. Nếu có `GBIF_DOWNLOAD_KEY` thì dùng lại | download key |
| `wait_for_download` | Sensor chế độ `reschedule`, hỏi trạng thái mỗi 60 giây, tối đa 3 giờ | thông tin download |
| `fetch` | Tải zip, giải nén, xóa zip, đánh dấu `_SUCCESS` | đường dẫn thư mục |
| `load_bronze` | Spark đọc Parquet, chọn cột, thêm metadata, ghi Iceberg | số dòng |

Mỗi task thử lại 1 lần sau 2 phút.

## 5. Luồng Silver (DAG `silver_occurrence`)

Một task `build_silver`:

1. Lấy lần tải GBIF mới nhất (theo `_ingested_at`).
2. Khử trùng theo `gbifid`.
3. Gắn lý do loại cho từng dòng.
4. Ghi dòng đạt vào `silver.occurrence`, dòng không đạt vào `silver.occurrence_quarantine`.
5. Trả về số dòng đạt, số dòng loại và số dòng theo từng lý do.

DAG chạy tay sau khi Bronze thành công.

## 6. Mô hình dữ liệu

### `lake.bronze.gbif_occurrence`
Partition theo `_download_key`, `countrycode`.

| Nhóm | Cột |
|---|---|
| Định danh | `gbifid`, `datasetkey`, `occurrenceid` |
| Phân loại | `kingdom`, `phylum`, `class`, `order`, `family`, `genus`, `species`, `scientificname`, `taxonkey`, `specieskey`, `taxonrank` |
| Địa điểm | `countrycode`, `stateprovince`, `decimallatitude`, `decimallongitude`, `coordinateuncertaintyinmeters` |
| Thời gian | `eventdate`, `year`, `month`, `day` |
| Nguồn gốc | `basisofrecord`, `individualcount`, `institutioncode`, `recordedby`, `license` |
| Chất lượng | `issue` (cờ do GBIF gắn) |
| Truy vết | `_download_key`, `_ingested_at`, `_source` |

### `lake.silver.occurrence`
Toàn bộ cột Bronze, khôi phục thêm `year`/`month`/`day` từ `eventdate` khi hợp lệ, thêm `observed_date` (DATE) và mã ô lục giác H3 (`h3_res5`, `h3_res7`).

### `lake.silver.occurrence_quarantine`
Toàn bộ cột Bronze, thêm `_reject_reason` (nhiều lý do ngăn bằng dấu phẩy, bao gồm cả bản sao trùng lặp sinh học).

## 7. Quy tắc chất lượng

| Mã lý do | Điều kiện loại |
|---|---|
| `missing_coordinates` | Vĩ độ hoặc kinh độ trống |
| `outside_vietnam_box` | Ngoài vĩ độ 6–24 hoặc kinh độ 102–118 |
| `country_mismatch` | `issue` chứa `COUNTRY_COORDINATE_MISMATCH` |
| `invalid_coordinate_flag` | `issue` chứa cờ tọa độ lỗi (`ZERO_COORDINATE`, `COORDINATE_INVALID`, `PRESUMED_SWAPPED_COORDINATE`, ...) |
| `country_or_grid_centroid` | Trùng tâm quốc gia Việt Nam (16°10'N, 107°50'E ± 0,001°) hoặc giao điểm độ nguyên không có độ sai số |
| `high_uncertainty` | Độ không chắc chắn trên 10.000 m |
| `invalid_year` | Năm nhỏ hơn 1700 hoặc lớn hơn năm nạp dữ liệu |
| `duplicate_observation` | Bản ghi quan sát trùng lặp sinh học (cùng loài, tọa độ, `observed_date`, `recordedby`), giữ lại 1 bản có độ chính xác cao nhất |

Dòng thiếu `species`, `year` hoặc độ không chắc chắn **không** bị loại.

Kết quả đo trên dữ liệu hiện tại nằm ở [roadmap.md](roadmap.md#số-liệu-đã-đo).

## 8. Chạy lại (idempotency)

| Bước | Cách làm | Đã kiểm chứng |
|---|---|---|
| Tải file | Bỏ qua nếu có `_SUCCESS` | Có (test và lần chạy lại `load_bronze`) |
| Bronze | Ghi đè đúng partition của download key | Chưa thử ghi đè trên dữ liệu thật |
| Silver | Dựng lại toàn bộ (`createOrReplace`) | Có: hai lần chạy cho cùng số dòng |

## 9. Quyết định thiết kế

| Quyết định | Lý do | Đánh đổi |
|---|---|---|
| Download API thay vì snapshot AWS | Snapshot không chia theo quốc gia, phải quét gần hết | Phải chờ GBIF chuẩn bị file (khoảng 17 phút) |
| Iceberg với Hadoop catalog | Không cần dịch vụ catalog khi chạy local | Không phù hợp nhiều tiến trình ghi đồng thời |
| Airflow + LocalExecutor | Quản lý DAG, retry và sensor rõ ràng, đủ gọn cho một máy | Không phân tán |
| Spark local trong task | Đơn giản, đủ cho 1,5 triệu dòng | Phải tách cluster khi mở rộng |
| Quarantine thay vì xóa | Kiểm tra lại được, đo được chất lượng | Tốn thêm dung lượng |
| Khung tọa độ kết hợp cờ GBIF | Mỗi cách bắt được lỗi cách kia sót | Khung còn thô, chưa dùng biên giới thật |

## 10. Giới hạn hiện tại

- Hai bảng Silver được ghi lần lượt, không nguyên tử giữa hai bảng.
- Silver dựng lại toàn bộ, chưa xử lý incremental (`MERGE INTO`).
- Chưa chuẩn hóa tên đồng nghĩa theo GBIF Backbone API và chưa nối IUCN Red List.
- Khung lọc biên giới chưa dùng đa giác ranh giới hành chính chi tiết.
- Mật khẩu mặc định chỉ dành cho máy local.
