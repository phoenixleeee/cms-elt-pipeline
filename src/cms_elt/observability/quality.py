"""Data quality contracts.

Lightweight validation run against the mart after each transform. Failures are
reported (and counted) rather than silently ignored, which is the difference
between a pipeline you can trust and one that quietly serves bad numbers.

Each check returns a DQResult; the orchestrator logs them and can decide to
fail the run if a critical check fails.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

import duckdb

if TYPE_CHECKING:
    from cms_elt.config import DatasetSpec


@dataclass
class DQResult:
    check: str
    passed: bool
    detail: str


def run_quality_checks(
    con: duckdb.DuckDBPyConnection,
    mart: str,
    spec: "DatasetSpec | None" = None,
) -> list[DQResult]:
    results: list[DQResult] = []

    cols = {r[1] for r in con.execute(f"PRAGMA table_info('{mart}');").fetchall()}

    # 1. Table is non-empty.
    n = int(con.execute(f"SELECT count(*) FROM {mart};").fetchone()[0])
    results.append(DQResult("non_empty", n > 0, f"{n} rows"))

    # 2. Primary key uniqueness on the dataset's natural key (single or composite).
    if spec is not None:
        key_cols = [spec.natural_key] if isinstance(spec.natural_key, str) else list(spec.natural_key)
        key_cols_present = [c for c in key_cols if c in cols]
        if key_cols_present:
            group_by = ", ".join(f'"{c}"' for c in key_cols_present)
            dupes = int(
                con.execute(
                    f"""
                    SELECT count(*) FROM (
                        SELECT {group_by} FROM {mart}
                        GROUP BY {group_by} HAVING count(*) > 1
                    );
                    """
                ).fetchone()[0]
            )
            results.append(DQResult("pk_unique", dupes == 0, f"{dupes} duplicate keys"))
    elif "facility_id" in cols:
        dupes = int(
            con.execute(
                f"""
                SELECT count(*) FROM (
                    SELECT facility_id FROM {mart}
                    GROUP BY facility_id HAVING count(*) > 1
                );
                """
            ).fetchone()[0]
        )
        results.append(DQResult("pk_unique", dupes == 0, f"{dupes} duplicate keys"))

    # 3. Score must be non-negative. CMS measures include rates and ratios that
    #    legitimately exceed 100 (e.g. days, per-100K counts), so only a floor of 0
    #    is a meaningful invariant across all measure types.
    if "score_numeric" in cols:
        bad = int(
            con.execute(
                f"""
                SELECT count(*) FROM {mart}
                WHERE score_numeric IS NOT NULL
                  AND score_numeric < 0;
                """
            ).fetchone()[0]
        )
        results.append(DQResult("score_in_range", bad == 0, f"{bad} negative scores"))

    return results
