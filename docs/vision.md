# Planet Intelligence: tầm nhìn và phạm vi

> Repo này là nền tảng của **Planet Intelligence**: một lakehouse dùng chung cho dữ liệu khoa học.
> Giai đoạn đầu chứng minh nền tảng bằng hai domain: **Wildlife** (đa dạng sinh học) và **Earth** (khí hậu),
> rồi trả lời một câu hỏi nối cả hai: *khí hậu ảnh hưởng thế nào đến mùa quan sát của các loài?*

## Phạm vi

| Mức | Nội dung |
|---|---|
| **Cam kết** | Core platform + Wildlife + Earth (khí hậu) |
| **Làm nếu còn sức** | Ocean (OBIS): dữ liệu cùng chuẩn Darwin Core với GBIF nên tái dùng được phần làm sạch |
| **Hướng phát triển** | Astronomy: quy mô và định dạng khác hẳn (Gaia có hàng tỷ nguồn), tách thành project riêng |

## Kiến trúc rút gọn

```
Nguồn (GBIF, IUCN, khí hậu) → Bronze → Silver → Gold (dbt) → PostGIS → Dashboard
                  Airflow · Spark · Iceberg · MinIO · dbt tests · H3
```

Chưa đưa vào MVP: Kafka, Airbyte, Trino, catalog riêng. Lineage và tài liệu lấy từ dbt docs; giám sát
từ log và metadata của Airflow. Chỉ thêm công nghệ khi có lý do cụ thể.

## Các phase

Chỉ chuyển phase khi phase trước **chạy được, có test và có tài liệu**.

| Phase | Nội dung | Xong khi | Ước tính* |
|---|---|---|---|
| 1. Core | Bronze GBIF (VN) bằng GBIF Download API; ingestion dùng chung giao diện cho nhiều nguồn; CI (ruff + pytest) | DAG chạy xanh, bảng Bronze truy vấn được | 3 tuần |
| 2. Wildlife | Silver (tọa độ, trùng lặp, ngày, taxonomy, H3); Gold bằng dbt; IUCN; kiểm tra chất lượng; benchmark khi mở rộng | Có bảng chất lượng, dbt tests pass, có số liệu benchmark | 6 tuần |
| 3. Earth | Khí hậu theo ô H3 và tháng, join với Wildlife | Trả lời được câu hỏi nối hai domain bằng bảng/biểu đồ | 4-5 tuần |
| 4. Hardening | Giám sát, Terraform + cloud, README tiếng Anh, sơ đồ, video demo | Có link demo, repo sạch | 3 tuần |

\*Tổng khoảng 16-17 tuần bán thời gian (10-15 giờ/tuần). Đây là ước đoán, chưa được kiểm chứng.

Chi tiết từng tuần của Phase 1-2 nằm ở [roadmap.md](roadmap.md).

## Nguyên tắc làm việc
- Lấy dữ liệu **lọc từ phía nguồn** (GBIF Download API), không quét cả kho.
- **Local-first** bằng Docker; đưa lên cloud ở Phase 4.
- Phát triển trên dữ liệu Việt Nam trước; mở rộng toàn cầu khi pipeline đã đúng.
- Ghi số liệu đo được (thời gian, GB, số dòng) ngay khi đo.

## Cấu trúc repo dự kiến (từ Phase 3)

```
platform/core/        ingestion dùng chung, Spark, cấu hình
domains/wildlife/     GBIF, IUCN, dbt models
domains/earth/        khí hậu, dbt models
dags/                 DAG theo domain
```

## Rủi ro

| Rủi ro | Cách giảm |
|---|---|
| Nguồn khí hậu chưa chọn (ERA5, NOAA, WorldClim khác nhau về cách truy cập và độ phân giải) | Chọn ở đầu Phase 3 sau khi thử thực tế |
| Phạm vi phình ra | Ocean và Astronomy chỉ nằm ở "hướng phát triển" |
| Phân tích tương quan bị hiểu là nhân quả | Ghi rõ giới hạn; kiểm soát độ phủ dữ liệu và sai lệch quan sát |
