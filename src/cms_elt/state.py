"""Pipeline state: watermarks and run history.

The watermark is the heart of incremental loading. After each successful run
for a dataset we record the source's `modified` timestamp. On the next run we
compare the source's current `modified` against the stored watermark and skip
the dataset entirely if nothing has changed. This is what stops the pipeline
from re-downloading 50M rows every night to capture a handful of changes.

Run history gives us observability: every run writes a row recording what
happened, how many records moved, and whether it succeeded.
"""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass

import duckdb


def init_state_tables(con: duckdb.DuckDBPyConnection) -> None:
    """Create the bookkeeping tables if they don't exist. Idempotent."""
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS _pipeline_watermark (
            dataset_name     VARCHAR PRIMARY KEY,
            source_modified  VARCHAR,      -- last-seen source 'modified' value
            last_loaded_at   TIMESTAMP,    -- when we last successfully loaded
            row_count        BIGINT        -- rows present after last load
        );
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS _pipeline_runs (
            run_id           VARCHAR,
            dataset_name     VARCHAR,
            started_at       TIMESTAMP,
            finished_at      TIMESTAMP,
            status           VARCHAR,      -- success | skipped | failed
            rows_extracted   BIGINT,
            rows_loaded      BIGINT,
            message          VARCHAR
        );
        """
    )


def get_watermark(con: duckdb.DuckDBPyConnection, dataset_name: str) -> str | None:
    """Return the last-seen source 'modified' value, or None if never loaded."""
    row = con.execute(
        "SELECT source_modified FROM _pipeline_watermark WHERE dataset_name = ?",
        [dataset_name],
    ).fetchone()
    return row[0] if row else None


def set_watermark(
    con: duckdb.DuckDBPyConnection,
    dataset_name: str,
    source_modified: str,
    row_count: int,
) -> None:
    """Upsert the watermark after a successful load."""
    con.execute(
        """
        INSERT INTO _pipeline_watermark (dataset_name, source_modified, last_loaded_at, row_count)
        VALUES (?, ?, ?, ?)
        ON CONFLICT (dataset_name) DO UPDATE SET
            source_modified = excluded.source_modified,
            last_loaded_at  = excluded.last_loaded_at,
            row_count       = excluded.row_count;
        """,
        [dataset_name, source_modified, dt.datetime.now(dt.timezone.utc), row_count],
    )


@dataclass
class RunRecord:
    run_id: str
    dataset_name: str
    started_at: dt.datetime
    finished_at: dt.datetime
    status: str
    rows_extracted: int
    rows_loaded: int
    message: str


def record_run(con: duckdb.DuckDBPyConnection, run: RunRecord) -> None:
    con.execute(
        """
        INSERT INTO _pipeline_runs
        (run_id, dataset_name, started_at, finished_at, status,
         rows_extracted, rows_loaded, message)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?);
        """,
        [
            run.run_id,
            run.dataset_name,
            run.started_at,
            run.finished_at,
            run.status,
            run.rows_extracted,
            run.rows_loaded,
            run.message,
        ],
    )
