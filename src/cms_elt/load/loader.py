"""Load stage (the 'L' in ELT).

Two layers:
  1. raw_<name>:     near-verbatim landing of extracted rows (load first, ask
                     questions later). Replaced wholesale each load.
  2. stg_<name>:     typed staging keyed on the natural key, populated by an
                     idempotent UPSERT so re-running a load never creates
                     duplicate rows.

Idempotency is the property that makes this safe to re-run after a crash:
running the same load twice leaves the warehouse in exactly one consistent
state, not two copies.
"""
from __future__ import annotations

import json

import duckdb

from cms_elt.config import DatasetSpec
from cms_elt.extract.base import ExtractResult


def load_raw(con: duckdb.DuckDBPyConnection, spec: DatasetSpec, result: ExtractResult) -> int:
    """Land extracted rows into raw_<name>. Replaced each run.

    Stored as one JSON column so we never lose source data to a schema guess;
    typing happens in the staging step.
    """
    raw_table = f"raw_{spec.name}"
    con.execute(f"DROP TABLE IF EXISTS {raw_table};")
    con.execute(f"CREATE TABLE {raw_table} (payload JSON);")
    if result.rows:
        con.executemany(
            f"INSERT INTO {raw_table} (payload) VALUES (?);",
            [[json.dumps(r)] for r in result.rows],
        )
    return result.row_count


def upsert_staging(con: duckdb.DuckDBPyConnection, spec: DatasetSpec, result: ExtractResult) -> int:
    """Idempotent upsert from raw into a typed staging table.

    Keyed on the dataset's natural key so repeated loads update-in-place rather
    than appending duplicates.
    """
    stg = f"stg_{spec.name}"
    key = spec.natural_key

    # Create the staging table from the observed keys on first sight.
    if result.rows:
        columns = sorted({k for row in result.rows for k in row.keys()})
    else:
        columns = [key]
    col_defs = ",\n            ".join(f'"{c}" VARCHAR' for c in columns)

    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {stg} (
            {col_defs},
            _loaded_at TIMESTAMP DEFAULT now(),
            PRIMARY KEY ("{key}")
        );
        """
    )

    # Make sure any newly-appeared columns exist (lightweight schema drift handling).
    existing = {r[1] for r in con.execute(f"PRAGMA table_info('{stg}');").fetchall()}
    for c in columns:
        if c not in existing:
            con.execute(f'ALTER TABLE {stg} ADD COLUMN "{c}" VARCHAR;')

    # UPSERT each row on the natural key.
    placeholders = ", ".join(["?"] * len(columns))
    update_clause = ", ".join(
        f'"{c}" = excluded."{c}"' for c in columns if c != key
    )
    sql = f"""
        INSERT INTO {stg} ({", ".join(f'"{c}"' for c in columns)})
        VALUES ({placeholders})
        ON CONFLICT ("{key}") DO UPDATE SET {update_clause};
    """ if update_clause else f"""
        INSERT INTO {stg} ({", ".join(f'"{c}"' for c in columns)})
        VALUES ({placeholders})
        ON CONFLICT ("{key}") DO NOTHING;
    """

    params = [[str(row.get(c)) if row.get(c) is not None else None for c in columns]
              for row in result.rows]
    if params:
        con.executemany(sql, params)

    count = con.execute(f"SELECT count(*) FROM {stg};").fetchone()[0]
    return int(count)
