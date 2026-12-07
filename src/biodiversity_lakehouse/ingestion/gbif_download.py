"""Lấy dữ liệu GBIF qua Download API (lọc theo quốc gia ở phía GBIF).

Luồng: yêu cầu download -> chờ GBIF chuẩn bị -> tải file zip -> giải nén ra thư mục cục bộ.
Dùng API công khai https://api.gbif.org/v1 (cần tài khoản gbif.org, xác thực Basic).
"""

from __future__ import annotations

import time
import zipfile
from pathlib import Path

import requests

from ..config import Settings

API = "https://api.gbif.org/v1"
FORMAT = "SIMPLE_PARQUET"

# Trạng thái kết thúc không thành công
FAILED_STATES = {"CANCELLED", "KILLED", "FAILED", "SUSPENDED", "FILE_ERASED"}


class DownloadFailed(RuntimeError):
    pass


def _auth(settings: Settings) -> tuple[str, str]:
    user = settings.gbif_user
    password = settings.gbif_password.get_secret_value()
    if not user or not password:
        raise DownloadFailed("Thiếu GBIF_USER / GBIF_PASSWORD trong .env")
    return user, password


def build_request_body(settings: Settings) -> dict:
    return {
        "creator": settings.gbif_user,
        "format": FORMAT,
        "predicate": {"type": "equals", "key": "COUNTRY", "value": settings.gbif_country},
    }


def request_download(settings: Settings, session: requests.Session | None = None) -> str:
    """Tạo yêu cầu download mới và trả về download key. Dùng lại key có sẵn nếu được đặt."""
    if settings.gbif_download_key:
        return settings.gbif_download_key
    s = session or requests.Session()
    resp = s.post(
        f"{API}/occurrence/download/request",
        json=build_request_body(settings),
        auth=_auth(settings),
        timeout=60,
    )
    resp.raise_for_status()
    return resp.text.strip().strip('"')


def get_status(key: str, session: requests.Session | None = None) -> dict:
    s = session or requests.Session()
    resp = s.get(f"{API}/occurrence/download/{key}", timeout=60)
    resp.raise_for_status()
    return resp.json()


def wait_until_ready(
    key: str,
    settings: Settings,
    session: requests.Session | None = None,
    sleep=time.sleep,
) -> dict:
    """Chờ download ở trạng thái SUCCEEDED; báo lỗi nếu thất bại hoặc quá thời gian."""
    deadline = time.monotonic() + settings.gbif_timeout_minutes * 60
    while True:
        info = get_status(key, session)
        status = info.get("status")
        if status == "SUCCEEDED":
            return info
        if status in FAILED_STATES:
            raise DownloadFailed(f"Download {key} kết thúc với trạng thái {status}")
        if time.monotonic() > deadline:
            raise DownloadFailed(f"Download {key} chưa xong sau {settings.gbif_timeout_minutes} phút")
        sleep(settings.gbif_poll_seconds)


def fetch_and_extract(
    key: str,
    info: dict,
    settings: Settings,
    session: requests.Session | None = None,
) -> Path:
    """Tải file zip (bỏ qua nếu đã có) và giải nén. Trả về thư mục chứa các file Parquet."""
    target = Path(settings.gbif_data_dir) / key
    done_marker = target / "_SUCCESS"
    if done_marker.exists():
        return target

    target.mkdir(parents=True, exist_ok=True)
    zip_path = target / f"{key}.zip"
    link = info.get("downloadLink") or f"{API}/occurrence/download/request/{key}.zip"
    s = session or requests.Session()
    with s.get(link, stream=True, timeout=120) as resp:
        resp.raise_for_status()
        with open(zip_path, "wb") as f:
            for chunk in resp.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)

    with zipfile.ZipFile(zip_path) as zf:
        zf.extractall(target)
    zip_path.unlink()
    done_marker.touch()
    return target
