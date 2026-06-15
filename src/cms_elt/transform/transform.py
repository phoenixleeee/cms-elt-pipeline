"""Transform stage (the 'T' in ELT).

Builds an analysis-ready 'mart' table from typed staging. Transforms run inside
the warehouse in SQL (the modern ELT pattern) rather than in Python, so they
operate on the full dataset efficiently and stay close to the data.

This is intentionally simple but real: it casts the mortality score to a numeric
type, tidies ownership into a coarse for-profit / non-profit / government bucket
(directly relevant to the hospital-ownership-vs-mortality question), and drops
rows with no usable score.
"""
from __future__ import annotations

import duckdb

from cms_elt.config import DatasetSpec


def build_mart(con: duckdb.DuckDBPyConnection, spec: DatasetSpec) -> int:
    """Create mart_<name> from stg_<name>. Returns row count."""
    stg = f"stg_{spec.name}"
    mart = f"mart_{spec.name}"

    cols = {r[1] for r in con.execute(f"PRAGMA table_info('{stg}');").fetchall()}

    # Only the complications_deaths-shaped data has score/ownership; guard so the
    # transform is safe across datasets with different columns.
    has_score = "score" in cols
    has_ownership = "ownership" in cols

    score_expr = (
        "TRY_CAST(score AS DOUBLE) AS score_numeric"
        if has_score else "CAST(NULL AS DOUBLE) AS score_numeric"
    )
    ownership_expr = (
        """CASE
              WHEN ownership ILIKE '%proprietary%' THEN 'for_profit'
              WHEN ownership ILIKE '%non-profit%' OR ownership ILIKE '%non profit%' THEN 'non_profit'
              WHEN ownership ILIKE '%government%' THEN 'government'
              ELSE 'other'
           END AS ownership_class"""
        if has_ownership else "'unknown' AS ownership_class"
    )

    select_extra = ", ".join(
        c for c in ("facility_name", "state", "measure_id", "denominator") if c in cols
    )
    select_extra = (", " + select_extra) if select_extra else ""

    con.execute(f"DROP TABLE IF EXISTS {mart};")
    con.execute(
        f"""
        CREATE TABLE {mart} AS
        SELECT
            "{spec.natural_key}" AS facility_id
            {select_extra},
            {score_expr},
            {ownership_expr}
        FROM {stg}
        {"WHERE TRY_CAST(score AS DOUBLE) IS NOT NULL" if has_score else ""};
        """
    )
    return int(con.execute(f"SELECT count(*) FROM {mart};").fetchone()[0])
