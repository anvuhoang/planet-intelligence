from biodiversity_lakehouse.config import Settings
from biodiversity_lakehouse.ingestion.gbif import COLUMNS


def test_warehouse_path():
    assert Settings(warehouse_bucket="wh").warehouse_path == "s3a://wh/"


def test_password_is_not_exposed_in_repr():
    s = Settings(gbif_password="secret-value")
    assert "secret-value" not in repr(s)
    assert s.gbif_password.get_secret_value() == "secret-value"


def test_bronze_columns_have_key_fields():
    for col in ("gbifid", "species", "decimallatitude", "decimallongitude", "countrycode"):
        assert col in COLUMNS
