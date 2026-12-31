"""Test dataset refreshes and ownership history."""
from __future__ import annotations

import duckdb
import pytest

from cms_elt import config
from cms_elt.config import DatasetSpec
from cms_elt.extract.mock_source import write_mock_dataset
from cms_elt.orchestrator import run_pipeline


@pytest.fixture(autouse=True)
def isolated_warehouse(tmp_path, monkeypatch):
    """Use a temporary warehouse and fixture directory."""
    monkeypatch.setattr(config, "WAREHOUSE_PATH", tmp_path / "cms.duckdb")
    monkeypatch.setattr(config, "MOCK_DIR", tmp_path / "mock")
    (tmp_path / "mock").mkdir()
    # restrict to a single dataset for fast, focused tests
    spec = config.DATASETS["complications_deaths"]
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
    assert _count("stg_complications_deaths") == 13  # 10 existing facilities and 3 new ones
    con = duckdb.connect(str(config.WAREHOUSE_PATH))
    dupes = con.execute(
        "SELECT count(*) FROM (SELECT facility_id, measure_id FROM stg_complications_deaths "
        "GROUP BY facility_id, measure_id HAVING count(*)>1)"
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
    assert _count("stg_complications_deaths") == before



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
    """An ownership change closes one period and opens the next."""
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
    """Reloading the same snapshot leaves the history unchanged."""
    spec = scd_warehouse
    write_mock_dataset(spec, n_rows=5, modified="2026-01-01")
    run_pipeline(source_mode="mock")

    run_pipeline(source_mode="mock", force=True)
    run_pipeline(source_mode="mock", force=True)

    assert _count("stg_hospital_ownership_history") == 5


def _fixture(spec, rows, modified="2026-03-01"):
    import json

    path = config.MOCK_DIR / f"{spec.name}.json"
    path.write_text(json.dumps({
        "meta": {"modified": modified}, "count": len(rows), "results": rows,
    }))


def test_measure_grain(isolated_warehouse):
    spec = isolated_warehouse
    rows = [{"facility_id": "010001", "measure_id": measure, "score": score}
            for measure, score in [("A", "12"), ("B", "120"), ("C", "Not Available")]]
    _fixture(spec, rows)
    for force in (False, True):
        run, = run_pipeline(force=force, source_mode="mock")
        assert (run.status, run.rows_extracted, run.rows_loaded) == ("success", 3, 3)
        with duckdb.connect(str(config.WAREHOUSE_PATH)) as con:
            assert con.execute("SELECT measure_id, score_numeric FROM mart_complications_deaths "
                               "ORDER BY measure_id").fetchall() == [("A", 12), ("B", 120)]
    _fixture(spec, rows[:1], "2026-04-01")
    assert run_pipeline(source_mode="mock")[0].rows_loaded == 1
    assert _count("stg_complications_deaths") == 1


def _snapshot():
    tables = ["raw_complications_deaths", "stg_complications_deaths",
              "mart_complications_deaths", "_pipeline_watermark"]
    with duckdb.connect(str(config.WAREHOUSE_PATH)) as con:
        return [con.execute(f"SELECT * FROM {table} ORDER BY ALL").fetchall() for table in tables]


@pytest.mark.parametrize("failure", ["duplicate", "negative", "missing_key", "blank_key"])
def test_failed_refresh(isolated_warehouse, failure):
    spec = isolated_warehouse
    write_mock_dataset(spec, n_rows=2)
    assert run_pipeline(source_mode="mock")[0].status == "success"
    before = _snapshot()
    row = {"facility_id": "123", "measure_id": "A", "score": "1"}
    if failure == "negative":
        row["score"] = "-1"
    if failure == "missing_key":
        del row["measure_id"]
    if failure == "blank_key":
        row["measure_id"] = " "
    _fixture(spec, [row, row] if failure == "duplicate" else [row])
    for _ in range(2):
        run, = run_pipeline(source_mode="mock")
        assert (run.status, run.rows_loaded) == ("failed", 0)
        assert _snapshot() == before
    assert _count("_pipeline_runs") == 3


def test_fixture_schema(scd_warehouse):
    from cms_elt.extract.mock import MockCMSExtractor

    write_mock_dataset(scd_warehouse)
    row = MockCMSExtractor().extract(scd_warehouse).rows[0]
    assert "ownership" in row
    assert not {"score", "measure_id", "denominator"}.intersection(row)


@pytest.mark.parametrize("failure", ["http", "partial", "metadata", "error_body"])
def test_live_failure_exit(isolated_warehouse, monkeypatch, failure):
    import sys
    import requests
    from cms_elt import cli
    from cms_elt.extract import live

    run_pipeline(source_mode="mock")
    before = _snapshot()
    monkeypatch.setattr(config, "SOURCE_MODE", "live")
    monkeypatch.setattr(sys, "argv", ["cms_elt", "run"])
    monkeypatch.setattr(live.time, "sleep", lambda seconds: None)
    row = {"facility_id": "001", "measure_id": "A", "score": "2"}

    def response(url, params, timeout):
        import json
        result = requests.Response()
        result.status_code = 500 if failure == "http" else 200
        if params is None:
            body = {} if failure == "metadata" else {"modified": "2026-05-01"}
        elif params["offset"]:
            body = {"results": [], "count": 2}
        else:
            body = {"results": [row], "count": 2 if failure == "partial" else 1}
            if failure == "error_body":
                body["error"] = "query failed"
        result._content = json.dumps(body).encode()
        return result

    monkeypatch.setattr(live.requests, "get", response)
    with pytest.raises(SystemExit) as exit_info:
        cli.main()
    assert exit_info.value.code == 1
    assert _snapshot() == before
    with duckdb.connect(str(config.WAREHOUSE_PATH)) as con:
        assert con.execute("SELECT count(*) FROM _pipeline_runs WHERE status='failed'").fetchone() == (1,)


def test_rejects_count_mismatch(isolated_warehouse):
    import json

    spec = isolated_warehouse
    write_mock_dataset(spec, n_rows=2)
    path = config.MOCK_DIR / f"{spec.name}.json"
    payload = json.loads(path.read_text())
    assert "ownership" not in payload["results"][0]
    payload["count"] = 3
    path.write_text(json.dumps(payload))
    run, = run_pipeline(source_mode="mock")
    assert run.status == "failed"
    assert _count("_pipeline_watermark") == 0


def test_history_rollback(scd_warehouse, monkeypatch):
    from cms_elt import orchestrator

    write_mock_dataset(scd_warehouse, n_rows=2)
    assert run_pipeline(source_mode="mock")[0].status == "success"
    before = _history_rows("10000")
    write_mock_dataset(scd_warehouse, n_rows=2, modified="2026-04-01",
                       ownership_overrides={"10000": "Proprietary"})

    def fail_transform(con, spec):
        raise RuntimeError("transform failed")

    monkeypatch.setattr(orchestrator, "build_mart", fail_transform)
    assert run_pipeline(source_mode="mock")[0].status == "failed"
    assert _history_rows("10000") == before


def test_paginated_live_measures(isolated_warehouse, monkeypatch):
    from cms_elt.extract import live

    def get_page(url, params=None):
        if params is None:
            return {"modified": "2026-05-01"}
        measure = ["A", "B"][params["offset"]]
        row = {"Facility ID": "001", "Measure ID": measure, "Score": "12"}
        return {"count": "2", "results": [row]}

    monkeypatch.setattr(live, "_get_json", get_page)
    run, = run_pipeline(source_mode="live")
    assert (run.status, run.rows_loaded) == ("success", 2)
    with duckdb.connect(str(config.WAREHOUSE_PATH)) as con:
        assert con.execute("SELECT facility_id, measure_id FROM mart_complications_deaths "
                           "ORDER BY measure_id").fetchall() == [("001", "A"), ("001", "B")]
    assert run_pipeline(source_mode="live")[0].status == "skipped"
