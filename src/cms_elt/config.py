"""Dataset keys, source settings and warehouse paths."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

# Paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
WAREHOUSE_DIR = DATA_DIR / "warehouse"
MOCK_DIR = DATA_DIR / "mock"
WAREHOUSE_PATH = WAREHOUSE_DIR / "cms.duckdb"

for _d in (RAW_DIR, WAREHOUSE_DIR, MOCK_DIR):
    _d.mkdir(parents=True, exist_ok=True)

SOURCE_MODE = os.environ.get("CMS_SOURCE_MODE", "mock")
CMS_API_BASE = "https://data.cms.gov/provider-data/api/1"

HTTP_TIMEOUT_SECONDS = 30
HTTP_MAX_RETRIES = 4
HTTP_BACKOFF_BASE_SECONDS = 1.0   # exponential: base * 2**attempt
PAGE_SIZE = 500                   # rows per page when paginating the datastore


@dataclass(frozen=True)
class DatasetSpec:
    """Identify a source distribution and its staging key."""
    name: str
    dataset_id: str
    index: int
    natural_key: "str | list[str]"
    description: str
    has_ownership_scd: bool = False


DATASETS: dict[str, DatasetSpec] = {
    "complications_deaths": DatasetSpec(
        name="complications_deaths",
        dataset_id="ynj2-r877",
        index=0,
        natural_key=["facility_id", "measure_id"],
        description="Complications and Deaths - Hospital (mortality + complication measures)",
    ),
    "hospital_general": DatasetSpec(
        name="hospital_general",
        dataset_id="xubh-q36u",
        index=0,
        natural_key="facility_id",
        description="Hospital General Information (ownership, type, location)",
        has_ownership_scd=True,
    ),
}
