"""Build reporting tables from staged records."""
from __future__ import annotations

import duckdb

from cms_elt.config import DatasetSpec


def build_mart(con: duckdb.DuckDBPyConnection, spec: DatasetSpec) -> int:
    """Create mart_<name> from stg_<name>. Returns row count."""
    stg = f"stg_{spec.name}"
    mart = f"mart_{spec.name}"

    cols = {r[1] for r in con.execute(f"PRAGMA table_info('{stg}');").fetchall()}

    key_cols = [spec.natural_key] if isinstance(spec.natural_key, str) else list(spec.natural_key)
    key_col_set = set(key_cols)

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

    # Key columns are selected first; exclude them from the extras to avoid duplicates.
    key_select = ",\n            ".join(f'"{c}"' for c in key_cols)
    extra_candidates = ("facility_name", "state", "measure_id", "denominator")
    select_extra = ", ".join(c for c in extra_candidates if c in cols and c not in key_col_set)
    select_extra = (", " + select_extra) if select_extra else ""

    con.execute(f"DROP TABLE IF EXISTS {mart};")
    con.execute(
        f"""
        CREATE TABLE {mart} AS
        SELECT
            {key_select}
            {select_extra},
            {score_expr},
            {ownership_expr}
        FROM {stg}
        {"WHERE TRY_CAST(score AS DOUBLE) IS NOT NULL" if has_score else ""};
        """
    )
    return int(con.execute(f"SELECT count(*) FROM {mart};").fetchone()[0])
