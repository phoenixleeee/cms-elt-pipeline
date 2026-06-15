"""Data quality contracts.

Lightweight validation run against the mart after each transform. Failures are
reported (and counted) rather than silently ignored, which is the difference
between a pipeline you can trust and one that quietly serves bad numbers.

Each check returns a DQResult; the orchestrator logs them and can decide to
fail the run if a critical check fails.
"""
from __future__ import annotations

from dataclasses import dataclass

import duckdb


@dataclass
class DQResult:
    check: str
    passed: bool
    detail: str


def run_quality_checks(con: duckdb.DuckDBPyConnection, mart: str) -> list[DQResult]:
    results: list[DQResult] = []

    cols = {r[1] for r in con.execute(f"PRAGMA table_info('{mart}');").fetchall()}

    # 1. Table is non-empty.
    n = int(con.execute(f"SELECT count(*) FROM {mart};").fetchone()[0])
    results.append(DQResult("non_empty", n > 0, f"{n} rows"))

    # 2. Primary key uniqueness (no duplicate facility_id).
    if "facility_id" in cols:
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

    # 3. Score within a plausible range (mortality measures are small positive %).
    if "score_numeric" in cols:
        bad = int(
            con.execute(
                f"""
                SELECT count(*) FROM {mart}
                WHERE score_numeric IS NOT NULL
                  AND (score_numeric < 0 OR score_numeric > 100);
                """
            ).fetchone()[0]
        )
        results.append(DQResult("score_in_range", bad == 0, f"{bad} out-of-range scores"))

    return results
