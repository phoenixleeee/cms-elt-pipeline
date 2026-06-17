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


# ---------------------------------------------------------------------------
# SCD ownership-history tests
# ---------------------------------------------------------------------------

@pytest.fixture()
def scd_warehouse(tmp_path, monkeypatch):
    """Isolated warehouse wired to hospital_general with SCD enabled."""
    monkeypatch.setattr(config, "WAREHOUSE_PATH", tmp_path / "cms.duckdb")
    monkeypatch.setattr(config, "MOCK_DIR", tmp_path / "mock")
    (tmp_path / "mock").mkdir(exist_ok=True)
    spec = DatasetSpec(
        "hospital_general", "xubh-q36u", 0, "facility_id", "test",
        has_ownership_scd=True,
    )
    monkeypatch.setattr(config, "DATASETS", {"hospital_general": spec})
    yield spec


def _history_rows(facility_id: str) -> list[tuple]:
    """Return all ownership history rows for a facility, ordered by effective_from."""
    con = duckdb.connect(str(config.WAREHOUSE_PATH))
    try:
        return con.execute(
            "SELECT ownership_class, effective_from, effective_to "
            "FROM stg_hospital_ownership_history "
            "WHERE facility_id = ? ORDER BY effective_from",
            [facility_id],
        ).fetchall()
    finally:
        con.close()


def test_scd_first_load_creates_open_periods(scd_warehouse):
    """Cold start: every facility gets exactly one open history row."""
    spec = scd_warehouse
    write_mock_dataset(spec, n_rows=5, modified="2026-01-01")
    run_pipeline(source_mode="mock")

    open_count = _count("stg_hospital_ownership_history")
    assert open_count == 5

    con = duckdb.connect(str(config.WAREHOUSE_PATH))
    closed = con.execute(
        "SELECT count(*) FROM stg_hospital_ownership_history WHERE effective_to IS NOT NULL"
    ).fetchone()[0]
    con.close()
    assert closed == 0


def test_scd_ownership_change_creates_new_period(scd_warehouse):
    """Changed ownership closes the old period and opens a new one — never overwrites."""
    spec = scd_warehouse
    # facility 10000 starts as "Voluntary non-profit - Private" (non_profit) via _make_row(0, ...)
    write_mock_dataset(spec, n_rows=5, modified="2026-01-01")
    run_pipeline(source_mode="mock")

    # Second load: flip facility 10000 to Proprietary (for_profit)
    write_mock_dataset(
        spec, n_rows=5, modified="2026-02-01",
        ownership_overrides={"10000": "Proprietary"},
    )
    run_pipeline(source_mode="mock")

    rows = _history_rows("10000")
    assert len(rows) == 2, f"expected 2 periods, got {rows}"

    old_class, old_from, old_to = rows[0]
    new_class, new_from, new_to = rows[1]

    assert old_class == "non_profit"
    assert old_to is not None, "old period must be closed"

    assert new_class == "for_profit"
    assert new_to is None, "new period must be open"

    # Unchanged facilities still have exactly one open period each
    for fid in ("10001", "10002", "10003", "10004"):
        fac_rows = _history_rows(fid)
        assert len(fac_rows) == 1
        assert fac_rows[0][2] is None  # effective_to is NULL


def test_scd_unchanged_ownership_is_idempotent(scd_warehouse):
    """Force-rerunning with identical source data never grows the history table."""
    spec = scd_warehouse
    write_mock_dataset(spec, n_rows=5, modified="2026-01-01")
    run_pipeline(source_mode="mock")

    run_pipeline(source_mode="mock", force=True)
    run_pipeline(source_mode="mock", force=True)

    assert _count("stg_hospital_ownership_history") == 5
