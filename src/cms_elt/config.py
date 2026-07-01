"""Central configuration for the CMS ELT pipeline.

One place to control what the pipeline pulls and how it behaves. The single
most important switch here is SOURCE_MODE: "live" hits the real CMS Provider
Data Catalog API; "mock" reads a local fixture that mimics the same response
shape so the full pipeline can run and be tested without network access.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

# --------------------------------------------------------------------------
# Paths
# --------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"          # landing zone for extracted JSON (the "L" in ELT)
WAREHOUSE_DIR = DATA_DIR / "warehouse"
MOCK_DIR = DATA_DIR / "mock"
WAREHOUSE_PATH = WAREHOUSE_DIR / "cms.duckdb"

for _d in (RAW_DIR, WAREHOUSE_DIR, MOCK_DIR):
    _d.mkdir(parents=True, exist_ok=True)

# --------------------------------------------------------------------------
# Source mode
# --------------------------------------------------------------------------
# "live"  -> real CMS API (requires network access to data.cms.gov)
# "mock"  -> local fixture that mimics CMS response shape (works offline)
# Override with:  export CMS_SOURCE_MODE=live
SOURCE_MODE = os.environ.get("CMS_SOURCE_MODE", "mock")

# Base URL for the CMS Provider Data Catalog (DKAN) API.
CMS_API_BASE = "https://data.cms.gov/provider-data/api/1"

# Polite HTTP settings for the live extractor.
HTTP_TIMEOUT_SECONDS = 30
HTTP_MAX_RETRIES = 4
HTTP_BACKOFF_BASE_SECONDS = 1.0   # exponential: base * 2**attempt
PAGE_SIZE = 500                   # rows per page when paginating the datastore


@dataclass(frozen=True)
class DatasetSpec:
    """Describes one CMS dataset the pipeline knows how to ingest.

    dataset_id is the stable identifier that does NOT change across refreshes,
    which is exactly why CMS recommends it for automated scripts. The numeric
    `index` is 0 for all current Provider Data Catalog datasets.
    """
    name: str                        # internal short name, used for table + file naming
    dataset_id: str                  # stable CMS dataset id
    index: int                       # distribution index (0 for all current datasets)
    natural_key: "str | list[str]"   # column(s) that uniquely identify a row (for idempotency)
    description: str
    has_ownership_scd: bool = False  # maintain SCD Type 2 ownership history for this dataset


# Datasets the pipeline ingests. Starting with mortality-relevant hospital data
# because it lines up with the hospital-ownership / mortality research thesis.
DATASETS: dict[str, DatasetSpec] = {
    "complications_deaths": DatasetSpec(
        name="complications_deaths",
        dataset_id="ynj2-r877",
        index=0,
        natural_key=["facility_id", "measure_id"],  # real API: one row per (facility, measure)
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
