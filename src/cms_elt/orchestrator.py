"""Refresh each changed dataset in a separate transaction."""
from __future__ import annotations

import datetime as dt
import uuid

import duckdb

from cms_elt import config
from cms_elt.config import DatasetSpec
from cms_elt.extract.mock import get_extractor
from cms_elt.load.loader import load_raw, replace_staging
from cms_elt.observability.quality import run_quality_checks
from cms_elt.state import (
    RunRecord,
    get_watermark,
    init_state_tables,
    record_run,
    set_watermark,
)
from cms_elt.transform.scd import apply_ownership_scd
from cms_elt.transform.transform import build_mart


def run_pipeline(force: bool = False, source_mode: str | None = None) -> list[RunRecord]:
    """Run the ELT for all configured datasets. Returns the run records."""
    mode = source_mode or config.SOURCE_MODE
    extractor = get_extractor(mode)

    if mode == "mock":
        from cms_elt.extract.mock_source import ensure_default_fixtures
        ensure_default_fixtures(config.DATASETS)

    con = duckdb.connect(str(config.WAREHOUSE_PATH))
    init_state_tables(con)

    runs: list[RunRecord] = []
    for spec in config.DATASETS.values():
        runs.append(_run_one(con, extractor, spec, force))

    con.close()
    return runs


def _run_one(con, extractor, spec: DatasetSpec, force: bool) -> RunRecord:
    run_id = uuid.uuid4().hex[:12]
    started = dt.datetime.now(dt.timezone.utc)

    def _finish(status, extracted, loaded, message) -> RunRecord:
        rec = RunRecord(
            run_id=run_id,
            dataset_name=spec.name,
            started_at=started,
            finished_at=dt.datetime.now(dt.timezone.utc),
            status=status,
            rows_extracted=extracted,
            rows_loaded=loaded,
            message=message,
        )
        record_run(con, rec)
        return rec

    in_transaction = False
    extracted = 0
    try:
        current_modified = extractor.get_source_modified(spec)
        stored = get_watermark(con, spec.name)

        if not force and stored is not None and stored == current_modified:
            return _finish("skipped", 0, 0,
                           f"source unchanged (modified={current_modified})")

        result = extractor.extract(spec)

        extracted = len(result.rows)
        if current_modified != result.source_modified:
            raise ValueError("Source version changed during extraction")
        con.execute("BEGIN")
        in_transaction = True
        load_raw(con, spec, result)
        staged = replace_staging(con, spec, result)

        if spec.has_ownership_scd:
            apply_ownership_scd(con, f"stg_{spec.name}", result.source_modified)

        mart = f"mart_{spec.name}"
        mart_count = build_mart(con, spec)
        raw_count = con.execute(f"SELECT count(*) FROM raw_{spec.name}").fetchone()[0]
        expected = staged
        if spec.name == "complications_deaths":
            expected = con.execute(
                f"SELECT count(*) FROM stg_{spec.name} WHERE TRY_CAST(score AS DOUBLE) IS NOT NULL"
            ).fetchone()[0]
        if raw_count != extracted or staged != extracted or mart_count != expected:
            raise ValueError(f"Row count mismatch: {extracted=}, {raw_count=}, {staged=}, "
                             f"{expected=}, {mart_count=}")

        checks = run_quality_checks(con, mart, spec)
        failed = [c for c in checks if not c.passed]
        check_summary = "; ".join(f"{c.check}:{'OK' if c.passed else 'FAIL'}" for c in checks)

        if failed:
            raise ValueError(f"Quality checks failed [{check_summary}]")

        set_watermark(con, spec.name, current_modified, staged)
        record = _finish("success", extracted, staged, f"loaded; checks [{check_summary}]")
        con.execute("COMMIT")
        return record
    except Exception as exc:
        if in_transaction:
            con.execute("ROLLBACK")
        return _finish("failed", extracted, 0, f"error: {exc}")
