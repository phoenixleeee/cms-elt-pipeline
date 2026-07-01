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


def _key_cols(spec: DatasetSpec) -> list[str]:
    """Normalize natural_key to a list regardless of whether it's a str or list."""
    return [spec.natural_key] if isinstance(spec.natural_key, str) else list(spec.natural_key)


def upsert_staging(con: duckdb.DuckDBPyConnection, spec: DatasetSpec, result: ExtractResult) -> int:
    """Idempotent upsert from raw into a typed staging table.

    Keyed on the dataset's natural key so repeated loads update-in-place rather
    than appending duplicates. natural_key may be a single column or a list for
    composite keys.
    """
    stg = f"stg_{spec.name}"
    keys = _key_cols(spec)

    # Create the staging table from the observed keys on first sight.
    if result.rows:
        columns = sorted({k for row in result.rows for k in row.keys()})
    else:
        columns = keys[:]
    col_defs = ",\n            ".join(f'"{c}" VARCHAR' for c in columns)
    pk_def = ", ".join(f'"{k}"' for k in keys)

    # If the table exists with a different PK or with extra columns not in the current
    # extract (e.g. schema drift or leftover columns from a different-mode run), drop
    # and recreate so the schema stays clean. PRAGMA raises if the table doesn't exist.
    try:
        existing_info = con.execute(f"PRAGMA table_info('{stg}');").fetchall()
    except Exception:
        existing_info = []
    if existing_info:
        existing_pk_cols = sorted(row[1] for row in existing_info if row[5] != 0)
        stg_non_system = {row[1] for row in existing_info if row[1] != "_loaded_at"}
        pk_mismatch = existing_pk_cols != sorted(keys)
        stale_cols = stg_non_system - set(columns)
        if pk_mismatch or stale_cols:
            con.execute(f"DROP TABLE IF EXISTS {stg};")

    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {stg} (
            {col_defs},
            _loaded_at TIMESTAMP DEFAULT now(),
            PRIMARY KEY ({pk_def})
        );
        """
    )

    # Make sure any newly-appeared columns exist (lightweight schema drift handling).
    existing = {r[1] for r in con.execute(f"PRAGMA table_info('{stg}');").fetchall()}
    for c in columns:
        if c not in existing:
            con.execute(f'ALTER TABLE {stg} ADD COLUMN "{c}" VARCHAR;')

    # UPSERT each row on the natural key.
    key_set = set(keys)
    placeholders = ", ".join(["?"] * len(columns))
    update_clause = ", ".join(
        f'"{c}" = excluded."{c}"' for c in columns if c not in key_set
    )
    conflict_cols = ", ".join(f'"{k}"' for k in keys)
    sql = f"""
        INSERT INTO {stg} ({", ".join(f'"{c}"' for c in columns)})
        VALUES ({placeholders})
        ON CONFLICT ({conflict_cols}) DO UPDATE SET {update_clause};
    """ if update_clause else f"""
        INSERT INTO {stg} ({", ".join(f'"{c}"' for c in columns)})
        VALUES ({placeholders})
        ON CONFLICT ({conflict_cols}) DO NOTHING;
    """

    params = [[str(row.get(c)) if row.get(c) is not None else None for c in columns]
              for row in result.rows]
    if params:
        con.executemany(sql, params)

    count = con.execute(f"SELECT count(*) FROM {stg};").fetchone()[0]
    return int(count)
