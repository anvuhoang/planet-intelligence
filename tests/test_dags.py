from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")

DAGS = Path(__file__).resolve().parents[1] / "dags"


def test_dags_import_without_errors():
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert bag.import_errors == {}
    assert {
        "bronze_gbif",
        "silver_occurrence",
        "iucn_redlist",
        "climate_earth",
        "gold_dbt",
        "maintenance_iceberg",
    } <= set(bag.dags)
