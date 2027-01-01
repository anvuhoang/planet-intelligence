from functools import lru_cache

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # S3 / MinIO storage
    s3_endpoint: str = "http://localhost:9000"
    minio_root_user: str = "minioadmin"
    minio_root_password: str = "minioadmin"
    warehouse_bucket: str = "warehouse"
    raw_bucket: str = "raw"

    # Spark local mode: sufficient heap with bounded threads prevents OOM on large Parquet shards
    spark_driver_memory: str = "4g"
    spark_cores: int = 4

    # GBIF Download API (gbif.org account)
    gbif_user: str = ""
    gbif_password: SecretStr = SecretStr("")
    gbif_country: str = "VN"
    # Optional existing download key to reuse a prepared archive instead of requesting a new one
    gbif_download_key: str = ""
    # Persistent Docker volume path for extracted downloads
    gbif_data_dir: str = "/opt/airflow/data/gbif"
    gbif_poll_seconds: int = 30
    gbif_timeout_minutes: int = 120

    # IUCN Red List Darwin Core Archive hosted on GBIF
    iucn_dwca_url: str = "https://hosted-datasets.gbif.org/datasets/iucn/iucn-latest.zip"
    iucn_data_dir: str = "/opt/airflow/data/iucn"

    # Open-Meteo Historical Weather API (ERA5 reanalysis)
    climate_api_url: str = "https://archive-api.open-meteo.com/v1/archive"
    climate_data_dir: str = "/opt/airflow/data/climate"
    climate_start_date: str = "2015-01-01"
    climate_end_date: str = "2025-12-31"
    climate_batch_size: int = 50
    climate_poll_delay_seconds: float = 0.5

    @property
    def warehouse_path(self) -> str:
        return f"s3a://{self.warehouse_bucket}/"


@lru_cache
def get_settings() -> Settings:
    return Settings()
