"""Live extractor for the CMS Provider Data Catalog (DKAN) API.

Endpoint shapes (verified against data.cms.gov docs):

  Metadata (cheap, gives us 'modified'):
    {BASE}/metastore/schemas/dataset/items/{dataset_id}

  Data (paginated):
    {BASE}/datastore/query/{dataset_id}/{index}?limit=&offset=

We use the stable dataset_id (not the distribution id, which changes every
refresh) exactly as CMS recommends for automated scripts.

Reliability features a founder would expect from infrastructure:
  - pagination over the full result set
  - retry with exponential backoff on transient failures
  - explicit timeout on every request
"""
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
            # 5xx and 429 are worth retrying; 4xx (except 429) are not.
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
    """Pulls real data from the CMS Provider Data Catalog API."""

    def get_source_modified(self, spec: DatasetSpec) -> str:
        url = f"{CMS_API_BASE}/metastore/schemas/dataset/items/{spec.dataset_id}"
        meta = _get_json(url)
        # 'modified' is an ISO-ish date string maintained by CMS per dataset.
        modified = meta.get("modified")
        if not modified:
            # Fall back to a stable hash of title+identifier so the pipeline
            # still functions if the field is ever absent.
            modified = str(meta.get("identifier") or spec.dataset_id)
        return str(modified)

    def extract(self, spec: DatasetSpec) -> ExtractResult:
        modified = self.get_source_modified(spec)
        base = f"{CMS_API_BASE}/datastore/query/{spec.dataset_id}/{spec.index}"

        rows: list[dict] = []
        offset = 0
        while True:
            page = _get_json(base, params={"limit": PAGE_SIZE, "offset": offset})
            results = page.get("results", [])
            rows.extend(results)
            # DKAN returns total under 'count'; stop when we've pulled it all.
            total = page.get("count")
            offset += len(results)
            if not results or (total is not None and offset >= int(total)):
                break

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
    """Lowercase + snake_case the column names CMS returns, then apply canonical renames.

    CMS column headers arrive in inconsistent casing/spacing across datasets;
    normalizing at the edge keeps every downstream stage simple.
    """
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
