# Vận hành và xử lý sự cố

Cách cài đặt lần đầu nằm ở [README](../README.md).

## Lệnh thường dùng

```powershell
docker compose up -d                 # bật (thêm --build khi sửa Dockerfile)
docker compose ps                    # trạng thái
docker compose logs -f airflow-scheduler
docker compose down                  # tắt, giữ dữ liệu
docker compose down -v               # tắt và XÓA toàn bộ dữ liệu
```

Ít RAM thì chỉ bật phần cần: `docker compose up -d airflow-webserver airflow-scheduler`.

## Kiểm tra

```powershell
docker compose exec airflow-scheduler pytest -q
docker compose exec airflow-scheduler ruff check src tests dags --ignore EXE002
```

## Xem file trong MinIO

MinIO bản này không có giao diện web:

```powershell
docker compose exec minio sh -c "mc alias set l http://localhost:9000 minioadmin minioadmin; mc ls --recursive l/warehouse"
```

## Chạy lại một bước bị lỗi

Trong Airflow: chọn DAG → **Grid** → bấm ô của task → **Clear task**. Task `load_bronze` chạy lại không
cần tải lại file.

Muốn dùng lại file GBIF đã chuẩn bị: đặt `GBIF_DOWNLOAD_KEY` trong `.env`, rồi chạy
`docker compose up -d` để container nhận biến mới.

## Sự cố đã gặp

| Triệu chứng | Nguyên nhân | Cách xử lý |
|---|---|---|
| Không kết nối được Docker API | Docker Desktop chưa chạy | Mở Docker Desktop, chờ sẵn sàng |
| `port is already allocated` | Cổng đang bị dùng | Đổi `AIRFLOW_PORT` trong `.env` |
| `UNABLE_TO_INFER_SCHEMA` / `CANNOT_READ_FILE_FOOTER` | File Parquet rỗng từ GBIF | Đã lọc trong `list_parquet_files` |
| `SparkUpgradeException: READ_ANCIENT_DATETIME` | Có ngày trước 1582 | Đã đặt `datetimeRebaseModeInRead=CORRECTED` |
| `OutOfMemoryError` | Heap nhỏ, nhiều luồng | `SPARK_DRIVER_MEMORY=4g`, `SPARK_CORES=4` |
| `pull access denied` cho MinIO | Image chính thức không còn công khai | Dùng `bitnamilegacy/minio` (đã cấu hình) |
| Docker trả lỗi 500, task chạy rất chậm | Máy cạn RAM hoặc đầy đĩa | Giải phóng tài nguyên, khởi động lại Docker |

## Giải phóng dung lượng Docker (Windows)

```powershell
docker system df          # xem phần nào chiếm chỗ
docker builder prune      # cache build
docker image prune        # image không tên
```

Lệnh trên không đụng volume. Đừng thêm `--volumes` nếu muốn giữ dữ liệu.

File đĩa ảo không tự nhỏ lại. Để trả chỗ cho Windows:

1. Khi Docker đang chạy: `wsl -d docker-desktop -e sh -c "fstrim -av"`
2. Thoát Docker Desktop, chạy `wsl --shutdown`.
3. Trong PowerShell quyền Administrator, chạy `diskpart`:

```
select vdisk file="%LOCALAPPDATA%\Docker\wsl\disk\docker_data.vhdx"
attach vdisk readonly
compact vdisk
detach vdisk
exit
```

Nếu `diskpart` không nhận biến `%LOCALAPPDATA%`, thay bằng đường dẫn đầy đủ.
