# Planet Intelligence: tầm nhìn và phạm vi

Planet Intelligence là một lakehouse dùng chung cho dữ liệu khoa học. Giai đoạn đầu chứng minh nền tảng
bằng hai domain: **Wildlife** (đa dạng sinh học) và **Earth** (khí hậu), rồi trả lời một câu hỏi nối cả
hai: *khí hậu liên quan thế nào đến mùa quan sát của các loài?*

## Vấn đề

Dữ liệu khoa học mở nằm rải rác ở nhiều tổ chức, khác định dạng, quy mô và chất lượng. Muốn phân tích
chung phải thu thập, làm sạch và chuẩn hóa lặp đi lặp lại. Dự án xây một pipeline dùng lại được: nguồn
mới chỉ cần thêm phần ingestion và quy tắc làm sạch, còn hạ tầng giữ nguyên.

## Câu hỏi nghiệp vụ
1. Số loài quan sát theo vùng và thời gian ở Việt Nam?
2. Loài nguy cấp (IUCN) tập trung ở đâu?
3. Khí hậu liên quan thế nào đến mùa quan sát của các loài?
4. Chất lượng dữ liệu theo nguồn đóng góp ra sao?

## Phạm vi

| Mức | Nội dung |
|---|---|
| **Cam kết** | Nền tảng lõi + Wildlife + Earth (khí hậu) |
| **Làm nếu còn sức** | Ocean (OBIS): cùng chuẩn Darwin Core với GBIF nên tái dùng được phần làm sạch |
| **Hướng phát triển** | Astronomy: quy mô và định dạng khác hẳn, tách thành dự án riêng |

**Không làm trong giai đoạn này:** streaming (Kafka), Airbyte, Trino, catalog riêng. Chỉ thêm công nghệ
khi có bài toán cụ thể cần đến.

## Kiến trúc khái niệm

```
Nguồn (GBIF, IUCN, khí hậu) → Bronze → Silver → Gold (dbt) → Serving → Dashboard
                  Airflow · Spark · Iceberg · MinIO · kiểm tra chất lượng · H3
```

Kiến trúc đang chạy được mô tả ở [architecture.md](architecture.md).

## Các phase

Chỉ chuyển phase khi phase trước **chạy được, có test và có tài liệu**.

| Phase | Nội dung | Xong khi | Ước tính* |
|---|---|---|---|
| 1. Core | Bronze GBIF (VN), CI, ingestion dùng chung | DAG chạy xanh, Bronze truy vấn được, CI xanh | 3 tuần |
| 2. Wildlife | Silver, Gold bằng dbt, dashboard nhỏ, incremental, IUCN, benchmark | Có bảng chất lượng, dbt tests pass, có số benchmark | 6 tuần |
| 3. Earth | Khí hậu theo ô H3 và tháng, nối với Wildlife | Trả lời được câu hỏi nối hai domain | 4-5 tuần |
| 4. Hardening | Giám sát, Terraform + cloud, video demo | Có link demo | 3 tuần |

\*Bán thời gian, 10-15 giờ/tuần. Là ước đoán, chưa được kiểm chứng.

Tiến độ: [roadmap.md](roadmap.md).

## Nguyên tắc
- Lọc dữ liệu **ở phía nguồn**, không quét cả kho.
- **Local-first** bằng Docker; đưa lên cloud ở Phase 4.
- Phát triển trên dữ liệu Việt Nam trước, mở rộng khi pipeline đã đúng.
- Không xóa dữ liệu lỗi; đưa vào quarantine kèm lý do.
- Ghi số liệu đo được ngay khi đo. Chỉ công bố những gì đã làm thật.

## Rủi ro

| Rủi ro | Cách giảm |
|---|---|
| Chưa chọn nguồn khí hậu (ERA5, NOAA, WorldClim khác nhau về cách truy cập và độ phân giải) | Thử thực tế ở đầu Phase 3 |
| Phạm vi phình ra | Ocean và Astronomy không thuộc cam kết |
| Tương quan bị hiểu là nhân quả | Ghi rõ giới hạn; kiểm soát độ phủ dữ liệu và sai lệch quan sát |
| Dữ liệu quan sát không đồng đều (nơi đông người ghi nhiều hơn) | Nêu rõ khi phân tích, không coi số bản ghi là số cá thể |
| Máy cá nhân hạn chế đĩa và RAM | Chỉ bật dịch vụ cần dùng, dọn cache Docker định kỳ |
