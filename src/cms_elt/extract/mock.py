"""Read local JSON fixtures."""
from __future__ import annotations

import json

from cms_elt import config
from cms_elt.config import DatasetSpec
from cms_elt.extract.base import ExtractResult


class MockCMSExtractor:
    def _load(self, spec: DatasetSpec) -> dict:
        path = config.MOCK_DIR / f"{spec.name}.json"
        if not path.exists():
            raise FileNotFoundError(
                f"No mock fixture for '{spec.name}'. "
                f"Run with fixtures generated (see mock_source.ensure_default_fixtures)."
            )
        return json.loads(path.read_text())

    def get_source_modified(self, spec: DatasetSpec) -> str:
        return str(self._load(spec)["meta"]["modified"])

    def extract(self, spec: DatasetSpec) -> ExtractResult:
        payload = self._load(spec)
        rows = payload["results"]
        return ExtractResult(
            source_modified=str(payload["meta"]["modified"]),
            rows=rows,
            row_count=int(payload["count"]),
        )


def get_extractor(source_mode: str):
    """Select the source implementation."""
    if source_mode == "live":
        from cms_elt.extract.live import LiveCMSExtractor
        return LiveCMSExtractor()
    return MockCMSExtractor()
