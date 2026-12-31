"""Check mart keys, row counts and scores."""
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

    n = int(con.execute(f"SELECT count(*) FROM {mart};").fetchone()[0])
    results.append(DQResult("non_empty", n > 0, f"{n} rows"))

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

    # Rates per 100,000 can exceed 100.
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
