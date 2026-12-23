"""Extract product and cart data from DummyJSON into dated raw JSON snapshots.

Every run writes one partition per ingestion date:

    data/raw/ingestion_date=YYYY-MM-DD/products.json
    data/raw/ingestion_date=YYYY-MM-DD/carts.json
    data/raw/ingestion_date=YYYY-MM-DD/_manifest.json

Re-running the same date is idempotent: files are replaced atomically, never appended.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from retail_pipeline.config import Settings, get_settings

logger = logging.getLogger(__name__)

ENDPOINTS: dict[str, dict[str, str]] = {
    "products": {"path": "/products", "list_key": "products"},
    "carts": {"path": "/carts", "list_key": "carts"},
}


class ExtractError(RuntimeError):
    """Raised when an upstream payload cannot be fetched or fails validation."""


@dataclass(frozen=True)
class ExtractResult:
    ingestion_date: str
    raw_dir: Path
    manifest_path: Path
    record_counts: dict[str, int]


def _build_session(retries: int = 3) -> requests.Session:
    retry = Retry(
        total=retries,
        connect=retries,
        read=retries,
        status=retries,
        backoff_factor=0.3,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update(
        {"User-Agent": "retail-pipeline/0.1 (+github.com/burkayilmaz/airflow-retail-pipeline)"}
    )
    return session


def _atomic_write_json(path: Path, payload: Any) -> None:
    """Write JSON to a temp file in the same directory, then rename into place."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
        tmp_path.replace(path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def fetch_records(
    session: requests.Session,
    base_url: str,
    endpoint: str,
    timeout: int,
    list_key: str,
) -> list[dict[str, Any]]:
    """Fetch all records for one endpoint and validate the envelope shape."""
    url = f"{base_url}{endpoint}"
    try:
        response = session.get(url, params={"limit": 0}, timeout=timeout)
    except requests.RequestException as exc:
        raise ExtractError(f"Request to {url} failed: {exc}") from exc

    if response.status_code != 200:
        raise ExtractError(f"Unexpected status {response.status_code} from {url}")

    try:
        payload = response.json()
    except ValueError as exc:
        raise ExtractError(f"Invalid JSON response from {url}") from exc

    if not isinstance(payload, dict) or list_key not in payload:
        raise ExtractError(f"Response from {url} does not contain key '{list_key}'")

    records = payload[list_key]
    if not isinstance(records, list) or not records:
        raise ExtractError(f"Response from {url} returned no records for '{list_key}'")

    for index, record in enumerate(records):
        if not isinstance(record, dict) or "id" not in record:
            raise ExtractError(f"Record {index} from {url} is missing an 'id' field")

    return records


def extract_snapshot(
    ingestion_date: date | str | None = None,
    settings: Settings | None = None,
    session: requests.Session | None = None,
) -> ExtractResult:
    """Fetch every configured endpoint and persist a raw snapshot partition."""
    settings = settings or get_settings()
    if ingestion_date is None:
        ingestion_date = datetime.now(UTC).date()
    if isinstance(ingestion_date, str):
        ingestion_date = date.fromisoformat(ingestion_date)

    partition = f"ingestion_date={ingestion_date.isoformat()}"
    raw_dir = settings.raw_dir / partition
    session = session or _build_session()
    ingested_at = datetime.now(UTC).isoformat(timespec="seconds")

    record_counts: dict[str, int] = {}
    sources: dict[str, dict[str, Any]] = {}

    # Fetch and validate everything before writing, so a partial failure leaves no bad partition.
    fetched: dict[str, list[dict[str, Any]]] = {}
    for name, spec in ENDPOINTS.items():
        records = fetch_records(
            session=session,
            base_url=settings.api_base_url,
            endpoint=spec["path"],
            timeout=settings.request_timeout,
            list_key=spec["list_key"],
        )
        fetched[name] = records
        record_counts[name] = len(records)

    for name, records in fetched.items():
        _atomic_write_json(raw_dir / f"{name}.json", records)
        sources[name] = {
            "endpoint": ENDPOINTS[name]["path"],
            "file": f"{name}.json",
            "record_count": record_counts[name],
        }
        logger.info("Wrote %d %s records to %s", record_counts[name], name, raw_dir)

    manifest = {
        "ingestion_date": ingestion_date.isoformat(),
        "ingested_at": ingested_at,
        "source_api": settings.api_base_url,
        "sources": sources,
    }
    manifest_path = raw_dir / "_manifest.json"
    _atomic_write_json(manifest_path, manifest)

    return ExtractResult(
        ingestion_date=ingestion_date.isoformat(),
        raw_dir=raw_dir,
        manifest_path=manifest_path,
        record_counts=record_counts,
    )
