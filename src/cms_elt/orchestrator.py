"""Orchestrator: run the incremental ELT for each configured dataset.

Flow per dataset:
  1. Ask the source for its current 'modified' timestamp (cheap).
  2. Compare to the stored watermark. If unchanged -> SKIP (this is the
     incremental gate; it is what avoids reprocessing unchanged data).
  3. Otherwise: extract -> load raw -> idempotent upsert to staging ->
     transform to mart -> run data-quality checks.
  4. Record the run and advance the watermark on success.

Designed so a crash mid-run is safe: raw is rebuilt, staging upserts are
idempotent, and the watermark only advances after everything succeeds, so the
next run simply redoes the work rather than skipping it.
"""
from __future__ import annotations

import datetime as dt
import uuid

import duckdb

from cms_elt import config
from cms_elt.config import DatasetSpec
from cms_elt.extract.mock import get_extractor
from cms_elt.load.loader import load_raw, upsert_staging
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

    # Mock mode needs fixtures present.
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

    try:
        current_modified = extractor.get_source_modified(spec)
        stored = get_watermark(con, spec.name)

        # ---- Incremental gate -------------------------------------------------
        if not force and stored is not None and stored == current_modified:
            return _finish("skipped", 0, 0,
                           f"source unchanged (modified={current_modified})")

        # ---- Extract ----------------------------------------------------------
        result = extractor.extract(spec)

        # ---- Load (raw + idempotent staging upsert) ---------------------------
        load_raw(con, spec, result)
        staged = upsert_staging(con, spec, result)

        # ---- SCD history (runs before mart so history is always current) ------
        if spec.has_ownership_scd:
            apply_ownership_scd(con, f"stg_{spec.name}", result.source_modified)

        # ---- Transform --------------------------------------------------------
        mart = f"mart_{spec.name}"
        build_mart(con, spec)

        # ---- Quality ----------------------------------------------------------
        checks = run_quality_checks(con, mart, spec)
        failed = [c for c in checks if not c.passed]
        check_summary = "; ".join(f"{c.check}:{'OK' if c.passed else 'FAIL'}" for c in checks)

        if failed:
            # Do NOT advance the watermark on a quality failure; force a retry next run.
            return _finish("failed", result.row_count, staged,
                           f"quality failed [{check_summary}]")

        # ---- Advance watermark on success ------------------------------------
        set_watermark(con, spec.name, current_modified, staged)
        return _finish("success", result.row_count, staged,
                       f"loaded; checks [{check_summary}]")

    except Exception as exc:  # noqa: BLE001 - we want to record any failure
        return _finish("failed", 0, 0, f"error: {exc}")
