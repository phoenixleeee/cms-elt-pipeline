"""Load normalized JSON and stage the current snapshot."""
from __future__ import annotations

import json

import duckdb

from cms_elt.config import DatasetSpec
from cms_elt.extract.base import ExtractResult


def load_raw(con: duckdb.DuckDBPyConnection, spec: DatasetSpec, result: ExtractResult) -> int:
    """Replace the raw table with normalized JSON records."""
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


def replace_staging(con: duckdb.DuckDBPyConnection, spec: DatasetSpec, result: ExtractResult) -> int:
    """Replace the complete snapshot so removed keys do not persist."""
    keys = _key_cols(spec)
    columns = sorted({name for row in result.rows for name in row})
    if not result.rows or result.row_count != len(result.rows):
        raise ValueError("Empty snapshot or source count mismatch")
    for row in result.rows:
        if any(row.get(k) is None or not str(row[k]).strip() for k in keys):
            raise ValueError(f"Missing key in {spec.name}: {keys}")

    def quote(name):
        return '"' + name.replace('"', '""') + '"'

    fields = ", ".join(f"{quote(c)} VARCHAR" for c in columns)
    primary = ", ".join(map(quote, keys))
    table = f"stg_{spec.name}"
    # A duplicate source key must fail the load before any rows can be merged.
    con.execute(f"CREATE OR REPLACE TABLE {table} "
                f"({fields}, _loaded_at TIMESTAMP DEFAULT now(), PRIMARY KEY ({primary}))")
    names = ", ".join(map(quote, columns))
    params = ", ".join("?" for _ in columns)
    con.executemany(f"INSERT INTO {table} ({names}) VALUES ({params})",
                    [[row.get(c) for c in columns] for row in result.rows])
    return con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
