"""Shared interface for CMS and local fixtures."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from cms_elt.config import DatasetSpec


@dataclass
class ExtractResult:
    """One dataset snapshot."""
    source_modified: str          # source's 'modified' timestamp (watermark value)
    rows: list[dict]              # the extracted records
    row_count: int


class Extractor(Protocol):
    def get_source_modified(self, spec: DatasetSpec) -> str:
        """Read the source version before fetching records."""
        ...

    def extract(self, spec: DatasetSpec) -> ExtractResult:
        """Full pull of all rows for the dataset."""
        ...
