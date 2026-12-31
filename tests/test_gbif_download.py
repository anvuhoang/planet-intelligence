import zipfile
from unittest.mock import MagicMock

import pytest

from biodiversity_lakehouse.config import Settings
from biodiversity_lakehouse.ingestion import gbif_download as gd


def make_settings(tmp_path, **kw):
    return Settings(
        gbif_user="user",
        gbif_password="pw",
        gbif_country="VN",
        gbif_data_dir=str(tmp_path),
        gbif_poll_seconds=0,
        **kw,
    )


def test_request_body_filters_by_country(tmp_path):
    body = gd.build_request_body(make_settings(tmp_path))
    assert body["format"] == "SIMPLE_PARQUET"
    assert body["predicate"] == {"type": "equals", "key": "COUNTRY", "value": "VN"}
    assert body["creator"] == "user"


def test_request_download_posts_and_returns_key(tmp_path):
    session = MagicMock()
    session.post.return_value.text = '"0001234-250101"\n'
    key = gd.request_download(make_settings(tmp_path), session)
    assert key == "0001234-250101"
    _, kwargs = session.post.call_args
    assert kwargs["auth"] == ("user", "pw")


def test_request_download_reuses_existing_key(tmp_path):
    session = MagicMock()
    key = gd.request_download(make_settings(tmp_path, gbif_download_key="abc"), session)
    assert key == "abc"
    session.post.assert_not_called()


def test_request_download_requires_credentials(tmp_path):
    with pytest.raises(gd.DownloadFailed):
        # explicit empty values so a real .env in the container can't leak in
        settings = Settings(gbif_user="", gbif_password="", gbif_data_dir=str(tmp_path))
        gd.request_download(settings, MagicMock())


def test_wait_until_ready_polls_until_succeeded(tmp_path):
    session = MagicMock()
    session.get.return_value.json.side_effect = [
        {"status": "PREPARING"},
        {"status": "RUNNING"},
        {"status": "SUCCEEDED", "downloadLink": "http://x/y.zip"},
    ]
    info = gd.wait_until_ready("k", make_settings(tmp_path), session, sleep=lambda _: None)
    assert info["status"] == "SUCCEEDED"
    assert session.get.call_count == 3


def test_wait_until_ready_raises_on_failure(tmp_path):
    session = MagicMock()
    session.get.return_value.json.return_value = {"status": "KILLED"}
    with pytest.raises(gd.DownloadFailed):
        gd.wait_until_ready("k", make_settings(tmp_path), session, sleep=lambda _: None)


def test_fetch_and_extract_is_idempotent(tmp_path):
    src = tmp_path / "src.zip"
    with zipfile.ZipFile(src, "w") as zf:
        zf.writestr("part-0.parquet", b"data")
    payload = src.read_bytes()

    session = MagicMock()
    resp = session.get.return_value.__enter__.return_value
    resp.iter_content.return_value = [payload]

    settings = make_settings(tmp_path / "data")
    out = gd.fetch_and_extract("k1", {"downloadLink": "http://x/k1.zip"}, settings, session)
    assert (out / "part-0.parquet").read_bytes() == b"data"
    assert not (out / "k1.zip").exists()

    gd.fetch_and_extract("k1", {}, settings, session)  # second call skips download
    assert session.get.call_count == 1
