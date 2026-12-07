from functools import lru_cache

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # S3 / MinIO
    s3_endpoint: str = "http://localhost:9000"
    minio_root_user: str = "minioadmin"
    minio_root_password: str = "minioadmin"
    warehouse_bucket: str = "warehouse"
    raw_bucket: str = "raw"

    # Spark (local mode): heap nhỏ + nhiều luồng sẽ gây OutOfMemory khi đọc Parquet của GBIF
    spark_driver_memory: str = "4g"
    spark_cores: int = 4

    # GBIF Download API (tài khoản gbif.org)
    gbif_user: str = ""
    gbif_password: SecretStr = SecretStr("")
    gbif_country: str = "VN"
    # Đặt key để dùng lại một download đã có, tránh yêu cầu GBIF tạo file mới
    gbif_download_key: str = ""
    # Nơi lưu file tải về (volume Docker); giữ lại để không tải lại
    gbif_data_dir: str = "/opt/airflow/data/gbif"
    gbif_poll_seconds: int = 30
    gbif_timeout_minutes: int = 120

    @property
    def warehouse_path(self) -> str:
        return f"s3a://{self.warehouse_bucket}/"


@lru_cache
def get_settings() -> Settings:
    return Settings()
