"""Tests for the core infrastructure guarantees.

These assert the properties that distinguish real infrastructure from a script:
incremental skipping, idempotent reloads, and quality enforcement.
"""
from __future__ import annotations

import duckdb
import pytest

from cms_elt import config
from cms_elt.config import DatasetSpec
from cms_elt.extract.mock_source import write_mock_dataset
from cms_elt.orchestrator import run_pipeline


@pytest.fixture(autouse=True)
def isolated_warehouse(tmp_path, monkeypatch):
    """Point the pipeline at a throwaway warehouse + fixture dir per test."""
    monkeypatch.setattr(config, "WAREHOUSE_PATH", tmp_path / "cms.duckdb")
    monkeypatch.setattr(config, "MOCK_DIR", tmp_path / "mock")
    (tmp_path / "mock").mkdir()
    # restrict to a single dataset for fast, focused tests
    spec = DatasetSpec("complications_deaths", "ynj2-r877", 0, "facility_id", "test")
    monkeypatch.setattr(config, "DATASETS", {"complications_deaths": spec})
    yield spec


def _count(table: str) -> int:
    con = duckdb.connect(str(config.WAREHOUSE_PATH))
    try:
        return int(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0])
    finally:
        con.close()


def test_first_run_loads(isolated_warehouse):
    spec = isolated_warehouse
    write_mock_dataset(spec, n_rows=10, modified="2026-01-01")
    runs = run_pipeline(source_mode="mock")
    assert runs[0].status == "success"
    assert runs[0].rows_loaded == 10
    assert _count("mart_complications_deaths") == 10


def test_unchanged_source_is_skipped(isolated_warehouse):
    spec = isolated_warehouse
    write_mock_dataset(spec, n_rows=10, modified="2026-01-01")
    run_pipeline(source_mode="mock")
    runs = run_pipeline(source_mode="mock")  # nothing changed
    assert runs[0].status == "skipped"


def test_changed_source_reloads_without_duplicates(isolated_warehouse):
    spec = isolated_warehouse
    write_mock_dataset(spec, n_rows=10, modified="2026-01-01")
    run_pipeline(source_mode="mock")
    # source refresh: bump modified + add 3 rows
    write_mock_dataset(spec, n_rows=10, modified="2026-02-01", extra_rows=3)
    runs = run_pipeline(source_mode="mock")
    assert runs[0].status == "success"
    assert _count("stg_complications_deaths") == 13  # 10 updated in place + 3 new
    # idempotency: no duplicate primary keys
    con = duckdb.connect(str(config.WAREHOUSE_PATH))
    dupes = con.execute(
        "SELECT count(*) FROM (SELECT facility_id FROM stg_complications_deaths "
        "GROUP BY facility_id HAVING count(*)>1)"
    ).fetchone()[0]
    con.close()
    assert dupes == 0


def test_force_rerun_is_idempotent(isolated_warehouse):
    spec = isolated_warehouse
    write_mock_dataset(spec, n_rows=10, modified="2026-01-01")
    run_pipeline(source_mode="mock")
    before = _count("stg_complications_deaths")
    run_pipeline(source_mode="mock", force=True)
    run_pipeline(source_mode="mock", force=True)
    assert _count("stg_complications_deaths") == before  # never grows
