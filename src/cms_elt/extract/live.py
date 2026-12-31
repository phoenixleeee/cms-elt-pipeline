"""Read CMS metadata and paginated records."""
from __future__ import annotations

import time

import requests

from cms_elt.config import (
    CMS_API_BASE,
    HTTP_BACKOFF_BASE_SECONDS,
    HTTP_MAX_RETRIES,
    HTTP_TIMEOUT_SECONDS,
    PAGE_SIZE,
    DatasetSpec,
)
from cms_elt.extract.base import ExtractResult


class _RetryableError(Exception):
    pass


def _get_json(url: str, params: dict | None = None) -> dict:
    """GET with retries + exponential backoff. Raises on permanent failure."""
    last_exc: Exception | None = None
    for attempt in range(HTTP_MAX_RETRIES):
        try:
            resp = requests.get(url, params=params, timeout=HTTP_TIMEOUT_SECONDS)
            if resp.status_code >= 500 or resp.status_code == 429:
                raise _RetryableError(f"HTTP {resp.status_code}")
            resp.raise_for_status()
            return resp.json()
        except (requests.RequestException, _RetryableError) as exc:
            last_exc = exc
            if attempt < HTTP_MAX_RETRIES - 1:
                sleep_s = HTTP_BACKOFF_BASE_SECONDS * (2 ** attempt)
                time.sleep(sleep_s)
            else:
                break
    raise RuntimeError(f"GET failed after {HTTP_MAX_RETRIES} attempts: {url} ({last_exc})")


class LiveCMSExtractor:
    """Read the CMS Provider Data Catalog."""

    def get_source_modified(self, spec: DatasetSpec) -> str:
        url = f"{CMS_API_BASE}/metastore/schemas/dataset/items/{spec.dataset_id}"
        meta = _get_json(url)
        modified = None if meta.get("error") else meta.get("modified")
        if not modified:
            raise ValueError("Missing CMS modification timestamp")
        return str(modified)

    def extract(self, spec: DatasetSpec) -> ExtractResult:
        modified = self.get_source_modified(spec)
        base = f"{CMS_API_BASE}/datastore/query/{spec.dataset_id}/{spec.index}"

        rows: list[dict] = []
        offset = 0
        while True:
            page = _get_json(base, params={"limit": PAGE_SIZE, "offset": offset})
            if page.get("error") or not isinstance(page.get("results"), list):
                raise ValueError("Invalid CMS response")
            if offset == 0:
                total = int(page["count"])
            if int(page["count"]) != total:
                raise ValueError("CMS count changed during extraction")
            results = page["results"]
            rows.extend(results)
            offset += len(results)
            if offset == total:
                break
            if not results or offset > total:
                raise ValueError(f"Received {offset} of {total} CMS rows")
        return ExtractResult(
            source_modified=modified,
            rows=_normalize_keys(rows),
            row_count=len(rows),
        )


# CMS uses inconsistent names across endpoints; map live API names → pipeline canonical names.
_COLUMN_RENAMES: dict[str, str] = {
    "hospital_ownership": "ownership",
}


def _normalize_keys(rows: list[dict]) -> list[dict]:
    """Normalize CMS field names before loading."""
    out = []
    for r in rows:
        out.append({_COLUMN_RENAMES.get(_snake(k), _snake(k)): v for k, v in r.items()})
    return out


def _snake(s: str) -> str:
    return (
        s.strip()
        .lower()
        .replace(" ", "_")
        .replace("-", "_")
        .replace("/", "_")
        .replace("(", "")
        .replace(")", "")
        .replace("%", "pct")
    )
