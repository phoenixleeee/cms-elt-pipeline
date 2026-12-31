"""Generate local hospital and measure fixtures."""
from __future__ import annotations

import json
import random

from cms_elt import config
from cms_elt.config import DatasetSpec

_OWNERSHIP_TYPES = [
    "Voluntary non-profit - Private",
    "Proprietary",
    "Government - Local",
    "Government - State",
]
_STATES = ["MO", "IL", "CA", "NY", "TX"]


def _make_row(i: int, modified_tag: str) -> dict:
    """One synthetic hospital row with mortality-style fields."""
    rng = random.Random(i)  # deterministic per row id
    return {
        "facility_id": f"{10000 + i}",
        "facility_name": f"Mock Hospital {i}",
        "state": _STATES[i % len(_STATES)],
        "ownership": _OWNERSHIP_TYPES[i % len(_OWNERSHIP_TYPES)],
        "measure_id": "MORT_30_AMI",
        "score": round(10 + rng.random() * 5 + (0.5 if modified_tag != "v1" else 0), 2),
        "denominator": rng.randint(100, 800),
    }


def write_mock_dataset(
    spec: DatasetSpec,
    n_rows: int = 25,
    modified: str = "2026-01-01",
    extra_rows: int = 0,
    ownership_overrides: dict[str, str] | None = None,
) -> None:
    """Write a snapshot with optional ownership changes."""
    total = n_rows + extra_rows
    rows = [_make_row(i, modified) for i in range(total)]
    for row in rows:
        if spec.has_ownership_scd:
            for field in ("measure_id", "score", "denominator"):
                del row[field]
        else:
            del row["ownership"]
    if spec.has_ownership_scd and ownership_overrides:
        for row in rows:
            if row["facility_id"] in ownership_overrides:
                row["ownership"] = ownership_overrides[row["facility_id"]]
    payload = {
        "meta": {"identifier": spec.dataset_id, "modified": modified},
        "count": total,
        "results": rows,
    }
    path = config.MOCK_DIR / f"{spec.name}.json"
    path.write_text(json.dumps(payload, indent=2))


def ensure_default_fixtures(datasets: dict[str, DatasetSpec]) -> None:
    """Create initial fixtures if none exist yet."""
    for spec in datasets.values():
        path = config.MOCK_DIR / f"{spec.name}.json"
        if not path.exists():
            write_mock_dataset(spec, n_rows=25, modified="2026-01-01")
