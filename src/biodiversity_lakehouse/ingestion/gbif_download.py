"""GBIF Download API client (server-side country filtering before transfer).

Flow: request download -> poll until GBIF prepares archive -> download zip -> extract locally.
Uses the public API https://api.gbif.org/v1 with HTTP Basic authentication.
"""

from __future__ import annotations

import time
import zipfile
from pathlib import Path

import requests

from ..config import Settings

API = "https://api.gbif.org/v1"
FORMAT = "SIMPLE_PARQUET"

FAILED_STATES = {"CANCELLED", "KILLED", "FAILED", "SUSPENDED", "FILE_ERASED"}


class DownloadFailed(RuntimeError):
    pass


def _auth(settings: Settings) -> tuple[str, str]:
    user = settings.gbif_user
    password = settings.gbif_password.get_secret_value()
    if not user or not password:
        raise DownloadFailed("Missing GBIF_USER or GBIF_PASSWORD in .env")
    return user, password


def build_request_body(settings: Settings) -> dict:
    return {
        "creator": settings.gbif_user,
        "format": FORMAT,
        "predicate": {"type": "equals", "key": "COUNTRY", "value": settings.gbif_country},
    }


def request_download(settings: Settings, session: requests.Session | None = None) -> str:
    """Submit a new download request and return its key, or reuse an existing configured key."""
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
    """Poll until the download reaches SUCCEEDED; raise DownloadFailed on failure or timeout."""
    deadline = time.monotonic() + settings.gbif_timeout_minutes * 60
    while True:
        info = get_status(key, session)
        status = info.get("status")
        if status == "SUCCEEDED":
            return info
        if status in FAILED_STATES:
            raise DownloadFailed(f"Download {key} ended with terminal status {status}")
        if time.monotonic() > deadline:
            msg = f"Download {key} did not complete within {settings.gbif_timeout_minutes} minutes"
            raise DownloadFailed(msg)
        sleep(settings.gbif_poll_seconds)


def fetch_and_extract(
    key: str,
    info: dict,
    settings: Settings,
    session: requests.Session | None = None,
) -> Path:
    """Download the zip archive (skipping if _SUCCESS exists) and extract Parquet shards."""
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
            f.writelines(resp.iter_content(chunk_size=1024 * 1024))

    with zipfile.ZipFile(zip_path) as zf:
        zf.extractall(target)
    zip_path.unlink()
    done_marker.touch()
    return target
