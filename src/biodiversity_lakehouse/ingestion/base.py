"""Shared ingestion contract across external scientific data sources."""

from __future__ import annotations

from pathlib import Path
from typing import Protocol, runtime_checkable

from pyspark.sql import SparkSession

from ..config import Settings


@runtime_checkable
class IngestionSource(Protocol):
    """Common interface for multi-source Bronze ingestion adapters."""

    name: str
    bronze_table: str

    def fetch(self, settings: Settings) -> Path:
        """Download and extract raw source files to local storage idempotently."""
        ...

    def load_bronze(self, spark: SparkSession, data_path: Path) -> int:
        """Load extracted raw files into the source's Bronze Iceberg table and return row count."""
        ...
