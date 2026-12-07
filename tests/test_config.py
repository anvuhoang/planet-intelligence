from biodiversity_lakehouse.config import Settings
from biodiversity_lakehouse.ingestion.gbif import COLUMNS, list_parquet_files


def test_warehouse_path():
    assert Settings(warehouse_bucket="wh").warehouse_path == "s3a://wh/"


def test_password_is_not_exposed_in_repr():
    s = Settings(gbif_password="secret-value")
    assert "secret-value" not in repr(s)
    assert s.gbif_password.get_secret_value() == "secret-value"


def test_list_parquet_files_skips_empty_and_marker_files(tmp_path):
    (tmp_path / "occurrence.parquet").mkdir()
    (tmp_path / "occurrence.parquet" / "000000").write_bytes(b"")
    (tmp_path / "occurrence.parquet" / "000001").write_bytes(b"PAR1")
    (tmp_path / "_SUCCESS").write_bytes(b"x")
    files = list_parquet_files(str(tmp_path))
    assert [f.rsplit("/", 1)[-1].rsplit("\\", 1)[-1] for f in files] == ["000001"]


def test_bronze_columns_have_key_fields():
    for col in ("gbifid", "species", "decimallatitude", "decimallongitude", "countrycode"):
        assert col in COLUMNS
