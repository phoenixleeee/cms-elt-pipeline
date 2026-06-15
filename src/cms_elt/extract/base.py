"""Extractor interface.

An extractor's job is narrow: given a DatasetSpec, report the source's current
`modified` timestamp (cheap, used for the watermark check) and, if needed,
stream the rows. Keeping this behind an interface is what lets the live CMS
extractor and the offline mock extractor be swapped with a single config flag.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterator, Protocol

from cms_elt.config import DatasetSpec


@dataclass
class ExtractResult:
    """What an extractor returns from a full pull."""
    source_modified: str          # source's 'modified' timestamp (watermark value)
    rows: list[dict]              # the extracted records
    row_count: int


class Extractor(Protocol):
    def get_source_modified(self, spec: DatasetSpec) -> str:
        """Cheap call: return the source's current 'modified' timestamp.

        Used for the incremental check before doing any heavy extraction.
        """
        ...

    def extract(self, spec: DatasetSpec) -> ExtractResult:
        """Full pull of all rows for the dataset."""
        ...
