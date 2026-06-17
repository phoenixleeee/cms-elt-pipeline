"""Slowly-changing dimension (SCD Type 2) for hospital ownership.

Instead of overwriting the ownership column on each load, this module maintains
a history table that records every distinct ownership period for each facility,
with effective_from / effective_to date boundaries.

The merge is two steps, both idempotent:
  1. Close any open period whose ownership no longer matches the staging row.
  2. Open a new period for any facility that has no open period with the
     current ownership value.

Running twice with identical source data produces no new rows because the
NOT EXISTS guard in step 2 and the ON CONFLICT DO NOTHING clause together
prevent duplicates even on a forced re-run.
"""
from __future__ import annotations

import duckdb

HISTORY_TABLE = "stg_hospital_ownership_history"

_OWNERSHIP_CLASS_EXPR = """
    CASE
        WHEN ownership ILIKE '%proprietary%' THEN 'for_profit'
        WHEN ownership ILIKE '%non-profit%' OR ownership ILIKE '%non profit%' THEN 'non_profit'
        WHEN ownership ILIKE '%government%' THEN 'government'
        ELSE 'other'
    END
""".strip()


def _ensure_history_table(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {HISTORY_TABLE} (
            facility_id     VARCHAR  NOT NULL,
            ownership       VARCHAR,
            ownership_class VARCHAR,
            effective_from  DATE     NOT NULL,
            effective_to    DATE,
            PRIMARY KEY (facility_id, effective_from)
        );
        """
    )


def apply_ownership_scd(
    con: duckdb.DuckDBPyConnection,
    stg_table: str,
    source_modified: str,
) -> int:
    """Merge current staging ownership into the history table.

    source_modified is the source dataset's 'modified' string (e.g. '2026-02-01');
    it becomes the effective_from date for any newly opened periods, and the
    day before it becomes the effective_to for any periods being closed.

    Returns the count of currently open periods after the merge.
    """
    _ensure_history_table(con)

    # Step 1: close open periods where ownership has changed.
    con.execute(
        f"""
        UPDATE {HISTORY_TABLE} h
        SET    effective_to = CAST(? AS DATE) - INTERVAL '1 day'
        WHERE  h.effective_to IS NULL
          AND  EXISTS (
                 SELECT 1
                 FROM   {stg_table} s
                 WHERE  s.facility_id = h.facility_id
                   AND  s.ownership IS DISTINCT FROM h.ownership
               );
        """,
        [source_modified],
    )

    # Step 2: open new periods for changed or brand-new facilities.
    con.execute(
        f"""
        INSERT INTO {HISTORY_TABLE}
            (facility_id, ownership, ownership_class, effective_from, effective_to)
        SELECT
            s.facility_id,
            s.ownership,
            {_OWNERSHIP_CLASS_EXPR} AS ownership_class,
            CAST(? AS DATE)         AS effective_from,
            NULL                    AS effective_to
        FROM {stg_table} s
        WHERE s.ownership IS NOT NULL
          AND NOT EXISTS (
                SELECT 1
                FROM   {HISTORY_TABLE} h
                WHERE  h.facility_id  = s.facility_id
                  AND  h.effective_to IS NULL
                  AND  h.ownership    = s.ownership
              )
        ON CONFLICT (facility_id, effective_from) DO NOTHING;
        """,
        [source_modified],
    )

    return int(
        con.execute(
            f"SELECT count(*) FROM {HISTORY_TABLE} WHERE effective_to IS NULL;"
        ).fetchone()[0]
    )
